/**
 * MQTT Receive integration tests.
 *
 * These run the operation against a real Eclipse Mosquitto broker started with
 * Testcontainers, so they need a container runtime (e.g. Docker). If one is not
 * available the broker tests are skipped with a warning, unless the
 * MQTT_TESTS_REQUIRE_DOCKER environment variable is set, in which case they fail.
 *
 * The tests for a broker which refuses, stops responding or drops the connection
 * use a stand-in broker, which needs no container runtime.
 *
 * @author Configured Things Ltd. [getconfigured@configuredthings.com]
 * @copyright Crown Copyright 2026
 * @license Apache-2.0
 */

import assert from "assert";
import mqtt from "mqtt";

import TestRegister from "../../lib/TestRegister.mjs";
import Chef from "../../../src/core/Chef.mjs";
import MQTTReceive from "../../../src/core/operations/MQTTReceive.mjs";
import {
    mosquittoBroker, startStandInBroker, withDeadline, toArrayBuffer, assertOperationError
} from "../../lib/MQTTBrokers.mjs";
import it from "../assertionHandler.mjs";

const mosquitto = mosquittoBroker();

/**
 * Bakes a recipe starting with MQTT Receive and resolves with its output.
 *
 * @param {Array} args - The MQTT Receive arguments
 * @param {Object[]} [followingOps=[]] - Recipe steps to run on what is received
 * @returns {Promise<Buffer>}
 */
async function bakeReceive(args, followingOps=[]) {
    const result = await new Chef().bake(
        toArrayBuffer("ignored input"), [{op: "MQTT Receive", args}, ...followingOps]
    );
    assert.strictEqual(result.error, false);
    return Buffer.from(result.result);
}

/**
 * Splits Base64 lines output into the received strings.
 *
 * @param {Buffer} output
 * @returns {string[]}
 */
function decodeLines(output) {
    return output.toString("utf8").split("\n").map(line => Buffer.from(line, "base64").toString("utf8"));
}

/**
 * Publishes retained messages, which a subscriber receives as soon as it
 * subscribes.
 *
 * @param {Object} broker
 * @param {Array<Array>} messages - Pairs of topic and payload
 */
async function publishRetained(broker, messages) {
    const publisher = await mqtt.connectAsync(broker.mqttUrl, {reconnectPeriod: 0});
    try {
        for (const [topic, payload] of messages) {
            await publisher.publishAsync(topic, payload, {qos: 1, retain: true});
        }
    } finally {
        await publisher.endAsync();
    }
}

/**
 * Publishes a numbered message every 100ms while the action runs, so that some
 * arrive after it has subscribed.
 *
 * @param {Object} broker
 * @param {string} topic
 * @param {Function} action
 * @returns {Promise}
 */
async function publishWhile(broker, topic, action) {
    const publisher = await mqtt.connectAsync(broker.mqttUrl, {reconnectPeriod: 0});
    let count = 0;
    const timer = setInterval(() => publisher.publish(topic, String(count++), {qos: 1}), 100);
    try {
        return await action();
    } finally {
        clearInterval(timer);
        await publisher.endAsync(true);
    }
}

/**
 * Builds a SUBACK for a SUBSCRIBE packet.
 *
 * @param {Buffer} subscribe
 * @param {number} code - The granted QoS, or 0x80 for a refusal
 * @returns {Buffer}
 */
function suback(subscribe, code) {
    return Buffer.from([0x90, 0x03, subscribe[2], subscribe[3], code]);
}

/**
 * Builds a QoS 0 PUBLISH packet.
 *
 * @param {string} topic
 * @param {Buffer} payload
 * @returns {Buffer}
 */
function publishPacket(topic, payload) {
    const name = Buffer.from(topic);
    let remaining = 2 + name.length + payload.length;
    const header = [0x30];
    do {
        const byte = remaining % 128;
        remaining = Math.floor(remaining / 128);
        header.push(remaining > 0 ? byte | 0x80 : byte);
    } while (remaining > 0);
    return Buffer.concat([Buffer.from(header), Buffer.from([name.length >> 8, name.length & 0xff]), name, payload]);
}

/**
 * Runs the operation against a stand-in broker.
 *
 * @param {Function} onSubscribe
 * @param {Function} check - Called with the pending result and the broker
 * @param {string} [qos="1"]
 */
async function againstStandIn(onSubscribe, check, qos="1") {
    const op = new MQTTReceive();
    const broker = await startStandInBroker({onSubscribe});
    try {
        await check(withDeadline(op.run(toArrayBuffer(""), [broker.url, "a/b", qos, 1, 5, "Raw"])), broker);
    } finally {
        broker.stop();
    }
}

TestRegister.addApiTests([
    it("MQTT Receive: only runs when baked manually", () => {
        assert.strictEqual(new MQTTReceive().manualBake, true);
    }),

    it("MQTT Receive: has defaults for everything but the broker and topic filter", () => {
        const args = new MQTTReceive().args;

        assert.deepStrictEqual(args.map(arg => arg.name), [
            "MQTT broker URL", "Topic filter", "QoS", "Message count", "Timeout (seconds)", "Output format"
        ]);
        assert.strictEqual(args[2].value[args[2].defaultIndex], "1");
        assert.strictEqual(args[3].value, 1);
        assert.strictEqual(args[4].value, 10);
        assert.strictEqual(args[5].value[0], "Raw");
    }),

    it("MQTT Receive: outputs the bytes of a retained message", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        await publishRetained(broker, [["rx/binary", Buffer.from([0xff, 0x00, 0xfe, 0x80])]]);
        const output = await bakeReceive([broker.mqttUrl, "rx/binary"]);

        assert.strictEqual(output.toString("hex"), "ff00fe80");
    }),

    it("MQTT Receive: waits for a message published after it subscribes", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        const output = await publishWhile(broker, "rx/live", () => bakeReceive([broker.mqttUrl, "rx/live"]));

        assert.match(output.toString("utf8"), /^\d+$/);
    }),

    it("MQTT Receive: receives over WebSockets", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        await publishRetained(broker, [["rx/ws", "over a websocket"]]);
        const output = await bakeReceive([broker.wsUrl, "rx/ws"]);

        assert.strictEqual(output.toString("utf8"), "over a websocket");
    }),

    it("MQTT Receive: receives from wildcard topic filters as Base64 lines", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        await publishRetained(broker, [["rx/wild/a/temp", "line one\nline two"], ["rx/wild/b/temp", "other"]]);
        for (const filter of ["rx/wild/+/temp", "rx/wild/#"]) {
            const output = await bakeReceive([broker.mqttUrl, filter, "1", 2, 5, "Base64 lines"]);

            assert.deepStrictEqual(decodeLines(output).sort(), ["line one\nline two", "other"]);
        }
    }),

    it("MQTT Receive: outputs messages in the order they arrive", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        const output = await publishWhile(
            broker, "rx/order",
            () => bakeReceive([broker.mqttUrl, "rx/order", "1", 3, 5, "Base64 lines"])
        );
        const numbers = decodeLines(output).map(Number);

        assert.deepStrictEqual(numbers, [numbers[0], numbers[0] + 1, numbers[0] + 2]);
    }),

    it("MQTT Receive: outputs no more than the requested number of messages", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        await publishRetained(broker, [["rx/count/1", "a"], ["rx/count/2", "b"], ["rx/count/3", "c"]]);
        const output = await bakeReceive([broker.mqttUrl, "rx/count/#", "1", 2, 5, "Base64 lines"]);

        assert.strictEqual(decodeLines(output).length, 2);
    }),

    it("MQTT Receive: outputs what has arrived when time runs out", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        await publishRetained(broker, [["rx/partial", "only one"]]);
        const output = await bakeReceive([broker.mqttUrl, "rx/partial", "1", 3, 1, "Base64 lines"]);

        assert.deepStrictEqual(decodeLines(output), ["only one"]);
    }),

    it("MQTT Receive: reports that nothing arrived in time", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        const op = new MQTTReceive();
        await assertOperationError(
            withDeadline(op.run(toArrayBuffer(""), [broker.mqttUrl, "rx/none", "1", 1, 1, "Raw"])),
            /No message received on rx\/none within 1s/
        );
    }),

    it("MQTT Receive: passes each message to later steps with Fork", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        await publishRetained(broker, [["rx/fork/1", "one"], ["rx/fork/2", "two"]]);
        const output = await bakeReceive(
            [broker.mqttUrl, "rx/fork/#", "1", 2, 5, "Base64 lines"],
            [
                {op: "Fork", args: ["\\n", "\\n", false]},
                {op: "From Base64", args: ["A-Za-z0-9+/=", true, false]},
                {op: "Merge", args: [true]}
            ]
        );

        assert.deepStrictEqual(output.toString("utf8").split("\n").sort(), ["one", "two"]);
    }),

    it("MQTT Receive: subscribes with the chosen QoS and disconnects", async () => {
        for (const qos of ["0", "1", "2"]) {
            let requested;
            await againstStandIn((socket, data) => {
                requested = data[data.length - 1];
                socket.write(suback(data, requested));
                socket.write(publishPacket("a/b", Buffer.from("x")));
            }, async (result, broker) => {
                // The stand-in broker never closes the connection itself
                assert.deepStrictEqual(await result, toArrayBuffer("x"));
                await withDeadline(broker.disconnected, 2000);
            }, qos);

            assert.strictEqual(requested, Number(qos));
        }
    }),

    it("MQTT Receive: reports a refused subscription", async () => {
        await againstStandIn(
            (socket, data) => socket.write(suback(data, 0x80)),
            result => assertOperationError(result, /Unable to subscribe to MQTT topic a\/b/)
        );
    }),

    it("MQTT Receive: times out if the subscription is never acknowledged", async () => {
        await againstStandIn(
            () => {},
            result => assertOperationError(result, /Unable to subscribe to MQTT topic a\/b - timed out after 10s/)
        );
    }),

    it("MQTT Receive: reports a connection closed while waiting", async () => {
        await againstStandIn(
            (socket, data) => {
                socket.write(suback(data, 1));
                setTimeout(() => socket.destroy(), 200);
            },
            result => assertOperationError(result, /Unable to receive from MQTT topic a\/b - connection closed/)
        );
    }),

    it("MQTT Receive: limits how much it will receive", async () => {
        await againstStandIn(
            (socket, data) => {
                socket.write(suback(data, 1));
                socket.write(publishPacket("a/b", Buffer.alloc(10 * 1024 * 1024 + 1)));
            },
            result => assertOperationError(result, /Received more than 10 MiB from a\/b/)
        );
    }),

    it("MQTT Receive: reports an unreachable broker", async () => {
        const op = new MQTTReceive();
        await assertOperationError(
            withDeadline(op.run(toArrayBuffer(""), ["mqtt://127.0.0.1:1", "a/b", "1", 1, 1, "Raw"])),
            /Unable to connect to MQTT broker/
        );
    }),

    it("MQTT loopback: Receive gets the bytes which Publish retained", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        const bytes = toArrayBuffer(Array.from({length: 256}, (_, i) => i));
        const published = await new Chef().bake(
            bytes.slice(0), [{op: "MQTT Publish", args: [broker.mqttUrl, "loop/retained", "1", true]}]
        );
        assert.strictEqual(published.error, false);

        const output = await bakeReceive([broker.mqttUrl, "loop/retained"]);

        assert.deepStrictEqual(output, Buffer.from(bytes));
    }),

    it("MQTT loopback: Receive gets what Publish sends while it waits, at each QoS", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        for (const qos of ["0", "1", "2"]) {
            const topic = `loop/live/${qos}`;
            let settled = false;
            const receiving = bakeReceive([broker.mqttUrl, topic, qos, 1, 5, "Raw"]);
            const done = () => {
                settled = true;
            };
            receiving.then(done, done);

            // Nothing is retained, so publish until the subscription is in place
            while (!settled) {
                const published = await new Chef().bake(
                    toArrayBuffer(`live ${qos}`), [{op: "MQTT Publish", args: [broker.wsUrl, topic, qos, false]}]
                );
                assert.strictEqual(published.error, false);
                await new Promise(resolve => setTimeout(resolve, 100));
            }

            assert.strictEqual((await receiving).toString("utf8"), `live ${qos}`);
        }
    }),

    it("MQTT loopback: one recipe can publish a message and receive it back", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        const result = await new Chef().bake(toArrayBuffer("round trip"), [
            {op: "MQTT Publish", args: [broker.mqttUrl, "loop/recipe", "1", true]},
            {op: "MQTT Receive", args: [broker.mqttUrl, "loop/recipe", "1", 1, 5, "Base64 lines"]}
        ]);

        // Base64 shows the output came from Receive, not straight through Publish
        assert.strictEqual(result.error, false);
        assert.strictEqual(Buffer.from(result.result).toString("utf8"), Buffer.from("round trip").toString("base64"));
    }),

    it("MQTT Receive: hides the password when it cannot connect", async () => {
        // Port 1 on localhost is closed, so this fails without needing a container
        for (const scheme of ["mqtt", "ws"]) {
            const broker = `${scheme}://alice:s3%40cret@127.0.0.1:1`;
            await assert.rejects(new MQTTReceive().run(toArrayBuffer(""), [broker, "a/b"]), err => {
                const shown = `Unable to connect to MQTT broker ${scheme}://alice:****@127.0.0.1:1 - `;
                assert.ok(err.message.startsWith(shown), err.message);
                assert.ok(!err.message.includes("cret"), err.message);
                return true;
            });
        }
    }),

    // Keep this last: it stops the shared broker container
    it("MQTT Receive: stops the broker", async () => {
        await mosquitto.stop();
    }),
]);

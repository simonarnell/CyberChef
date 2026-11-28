/**
 * MQTT Publish integration tests.
 *
 * These run the operation against a real Eclipse Mosquitto broker started with
 * Testcontainers, so they need a container runtime (e.g. Docker). If one is not
 * available the broker tests are skipped with a warning, unless the
 * MQTT_TESTS_REQUIRE_DOCKER environment variable is set, in which case they fail.
 *
 * The tests for a broker which stops responding or drops the connection use a
 * stand-in broker, which needs no container runtime.
 *
 * @author Configured Things Ltd. [getconfigured@configuredthings.com]
 * @copyright Crown Copyright 2026
 * @license Apache-2.0
 */

import assert from "assert";
import mqtt from "mqtt";

import TestRegister from "../../lib/TestRegister.mjs";
import Chef from "../../../src/core/Chef.mjs";
import MQTTPublish from "../../../src/core/operations/MQTTPublish.mjs";
import {
    mosquittoBroker, startStandInBroker, withDeadline, toArrayBuffer, assertOperationError
} from "../../lib/MQTTBrokers.mjs";
import it from "../assertionHandler.mjs";

const MESSAGE_TIMEOUT_MS = 5000;

const mosquitto = mosquittoBroker();

/**
 * Subscribes to a topic, runs the callback, then resolves with the next message
 * received on that topic.
 *
 * @param {string} url
 * @param {string} topic
 * @param {Function} action
 * @param {number} [subscribeQos=1] - A message arrives at the lower of this and the QoS it was published with
 * @returns {Promise<{payload: Buffer, qos: number, result: *}>}
 */
async function receiveWhile(url, topic, action, subscribeQos=1) {
    const subscriber = await mqtt.connectAsync(url, {reconnectPeriod: 0});
    try {
        const received = new Promise((resolve, reject) => {
            const timer = setTimeout(
                () => reject(new Error(`No message received on ${topic} within ${MESSAGE_TIMEOUT_MS}ms`)),
                MESSAGE_TIMEOUT_MS
            );
            subscriber.once("message", (t, payload, packet) => {
                clearTimeout(timer);
                resolve({topic: t, payload, qos: packet.qos});
            });
        });
        await subscriber.subscribeAsync(topic, {qos: subscribeQos});
        // Awaited together, so a timeout while the action is still running fails
        // this test rather than going unhandled
        const [message, result] = await Promise.all([received, action()]);
        return {...message, result};
    } finally {
        await subscriber.endAsync(true);
    }
}

/**
 * Bakes a recipe ending in MQTT Publish, as the app does, including the type
 * conversions between steps. Resolves to the bytes the broker delivered and the
 * bytes the recipe output, both as hex.
 *
 * @param {Object} broker
 * @param {string} topic
 * @param {ArrayBuffer} input
 * @param {Object[]} [precedingOps=[]] - Recipe steps to run before publishing
 * @returns {Promise<{published: string, output: string}>}
 */
async function bakeAndReceive(broker, topic, input, precedingOps=[]) {
    const recipe = [...precedingOps, {op: "MQTT Publish", args: [broker.mqttUrl, topic]}];
    const {payload, result} = await receiveWhile(
        broker.mqttUrl, topic,
        () => new Chef().bake(input, recipe)
    );

    assert.strictEqual(result.error, false);
    return {
        published: payload.toString("hex"),
        output: Buffer.from(result.result).toString("hex")
    };
}

/**
 * Bakes MQTT Publish over MQTT, failing if the recipe reports an error.
 *
 * @param {Object} broker
 * @param {string} input
 * @param {Array} args - The arguments after the broker URL
 * @returns {Promise}
 */
async function bakePublish(broker, input, args) {
    const result = await new Chef().bake(
        toArrayBuffer(input), [{op: "MQTT Publish", args: [broker.mqttUrl, ...args]}]
    );
    assert.strictEqual(result.error, false);
    assert.strictEqual(Buffer.from(result.result).toString("utf8"), input);
}

/**
 * Subscribes after the fact and resolves with the retained message the broker
 * holds for the topic, or null if none arrives.
 *
 * @param {Object} broker
 * @param {string} topic
 * @returns {Promise<{payload: string, retain: boolean}|null>}
 */
async function getRetained(broker, topic) {
    const subscriber = await mqtt.connectAsync(broker.mqttUrl, {reconnectPeriod: 0});
    try {
        let timer;
        const received = new Promise(resolve => {
            timer = setTimeout(() => resolve(null), 1500);
            subscriber.once("message", (t, payload, packet) => {
                clearTimeout(timer);
                resolve({payload: payload.toString("utf8"), retain: packet.retain});
            });
        });
        await subscriber.subscribeAsync(topic, {qos: 1});
        return await received;
    } finally {
        await subscriber.endAsync(true);
    }
}

TestRegister.addApiTests([
    it("MQTT Publish: publishes the input to the broker and returns it unchanged", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        const op = new MQTTPublish();
        const {payload, topic, result} = await receiveWhile(
            broker.mqttUrl, "cyberchef/test",
            () => op.run(toArrayBuffer("Hello MQTT"), [broker.mqttUrl, "cyberchef/test"])
        );

        assert.strictEqual(topic, "cyberchef/test");
        assert.strictEqual(payload.toString("utf8"), "Hello MQTT");
        assert.deepStrictEqual(result, toArrayBuffer("Hello MQTT"));
    }),

    it("MQTT Publish: publishes over WebSockets", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        const op = new MQTTPublish();
        const {payload} = await receiveWhile(
            broker.mqttUrl, "cyberchef/ws",
            () => op.run(toArrayBuffer("over a websocket"), [broker.wsUrl, "cyberchef/ws"])
        );

        assert.strictEqual(payload.toString("utf8"), "over a websocket");
    }),

    it("MQTT Publish: supports single level topics and non-ASCII payloads", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        const op = new MQTTPublish();
        const input = "température: 21°C 🌡️";
        const {payload} = await receiveWhile(
            broker.mqttUrl, "sensors",
            () => op.run(toArrayBuffer(input), [broker.mqttUrl, "sensors"])
        );

        assert.strictEqual(payload.toString("utf8"), input);
    }),

    it("MQTT Publish: publishes an empty message", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        const op = new MQTTPublish();
        const {payload, result} = await receiveWhile(
            broker.mqttUrl, "cyberchef/empty",
            () => op.run(new ArrayBuffer(0), [broker.mqttUrl, "cyberchef/empty"])
        );

        assert.strictEqual(payload.length, 0);
        assert.deepStrictEqual(result, new ArrayBuffer(0));
    }),

    it("MQTT Publish: publishes binary data byte for byte", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        // Not valid UTF-8
        const {published} = await bakeAndReceive(broker, "cyberchef/binary", toArrayBuffer([0xff, 0x00, 0xfe, 0x80]));

        assert.strictEqual(published, "ff00fe80");
    }),

    it("MQTT Publish: publishes and passes through every byte value", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        const bytes = Array.from({length: 256}, (_, i) => i);
        const {published, output} = await bakeAndReceive(broker, "cyberchef/all-bytes", toArrayBuffer(bytes));

        assert.strictEqual(published, Buffer.from(bytes).toString("hex"));
        assert.strictEqual(output, published);
    }),

    it("MQTT Publish: passes UTF-8 encoded input through unchanged", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        // "é" in UTF-8, which a round trip through a string turns into the single byte e9
        const {published, output} = await bakeAndReceive(broker, "cyberchef/passthrough", toArrayBuffer([0xc3, 0xa9]));

        assert.strictEqual(published, "c3a9");
        assert.strictEqual(output, "c3a9");
    }),

    it("MQTT Publish: publishes the bytes produced by an earlier step", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        const {published, output} = await bakeAndReceive(
            broker, "cyberchef/from-hex", toArrayBuffer("ff00fe80"),
            [{op: "From Hex", args: ["Auto"]}]
        );

        assert.strictEqual(published, "ff00fe80");
        assert.strictEqual(output, "ff00fe80");
    }),

    it("MQTT Publish: publishes with QoS 0", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        const topic = "cyberchef/qos0";
        const {qos, result} = await receiveWhile(
            broker.mqttUrl, topic,
            () => new Chef().bake(toArrayBuffer("x"), [{op: "MQTT Publish", args: [broker.mqttUrl, topic, "0"]}]),
            2
        );

        assert.strictEqual(result.error, false);
        assert.strictEqual(qos, 0);
    }),

    it("MQTT Publish: publishes with QoS 1", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        const topic = "cyberchef/qos1";
        const {qos, result} = await receiveWhile(
            broker.mqttUrl, topic,
            () => new Chef().bake(toArrayBuffer("x"), [{op: "MQTT Publish", args: [broker.mqttUrl, topic, "1"]}]),
            2
        );

        assert.strictEqual(result.error, false);
        assert.strictEqual(qos, 1);
    }),

    it("MQTT Publish: publishes with QoS 2", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        const topic = "cyberchef/qos2";
        const {qos, result} = await receiveWhile(
            broker.mqttUrl, topic,
            () => new Chef().bake(toArrayBuffer("x"), [{op: "MQTT Publish", args: [broker.mqttUrl, topic, "2"]}]),
            2
        );

        assert.strictEqual(result.error, false);
        assert.strictEqual(qos, 2);
    }),

    it("MQTT Publish: uses QoS 1 for a recipe that does not specify it", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        const topic = "cyberchef/qos-default";
        const {qos} = await receiveWhile(
            broker.mqttUrl, topic,
            () => new Chef().bake(toArrayBuffer("x"), [{op: "MQTT Publish", args: [broker.mqttUrl, topic]}]),
            2
        );

        assert.strictEqual(qos, 1);
    }),

    it("MQTT Publish: offers QoS 0, 1 and 2, defaulting to 1", () => {
        const arg = new MQTTPublish().args[2];

        assert.strictEqual(arg.name, "QoS");
        assert.deepStrictEqual(arg.value, ["0", "1", "2"]);
        assert.strictEqual(arg.value[arg.defaultIndex], "1");
    }),

    it("MQTT Publish: times out if a QoS 1 message is never acknowledged", async () => {
        const broker = await startStandInBroker();
        try {
            await assertOperationError(
                withDeadline(new MQTTPublish().run(toArrayBuffer("x"), [broker.url, "a/b", "1"])),
                /Unable to publish to MQTT topic a\/b - timed out after 10s/
            );
            // The connection must not be left open
            await withDeadline(broker.disconnected, 2000);
        } finally {
            broker.stop();
        }
    }),

    it("MQTT Publish: times out if a QoS 2 exchange is never completed", async () => {
        // Sends PUBREC, the first acknowledgement, but never PUBCOMP
        const broker = await startStandInBroker({onPublish: (socket, data) => {
            const idOffset = 4 + data.readUInt16BE(2);
            socket.write(Buffer.from([0x50, 0x02, data[idOffset], data[idOffset + 1]]));
        }});
        try {
            await assertOperationError(
                withDeadline(new MQTTPublish().run(toArrayBuffer("x"), [broker.url, "a/b", "2"])),
                /Unable to publish to MQTT topic a\/b - timed out after 10s/
            );
            await withDeadline(broker.disconnected, 2000);
        } finally {
            broker.stop();
        }
    }),

    it("MQTT Publish: reports a connection closed before the acknowledgement", async () => {
        const broker = await startStandInBroker({onPublish: socket => socket.destroy()});
        try {
            await assertOperationError(
                withDeadline(new MQTTPublish().run(toArrayBuffer("x"), [broker.url, "a/b", "1"]), 5000),
                /Unable to publish to MQTT topic a\/b - connection closed/
            );
        } finally {
            broker.stop();
        }
    }),

    it("MQTT Publish: does not wait for an acknowledgement with QoS 0", async () => {
        const broker = await startStandInBroker();
        try {
            const result = await withDeadline(
                new MQTTPublish().run(toArrayBuffer("x"), [broker.url, "a/b", "0"]), 5000
            );
            assert.deepStrictEqual(result, toArrayBuffer("x"));
        } finally {
            broker.stop();
        }
    }),

    it("MQTT Publish: offers a Retain checkbox which is off by default", () => {
        const arg = new MQTTPublish().args[3];

        assert.strictEqual(arg.name, "Retain");
        assert.strictEqual(arg.type, "boolean");
        assert.strictEqual(arg.value, false);
    }),

    it("MQTT Publish: does not retain a message unless asked to", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        await bakePublish(broker, "x", ["cyberchef/retain-default"]);
        await bakePublish(broker, "x", ["cyberchef/retain-off", "1", false]);

        assert.strictEqual(await getRetained(broker, "cyberchef/retain-default"), null);
        assert.strictEqual(await getRetained(broker, "cyberchef/retain-off"), null);
    }),

    it("MQTT Publish: retains the message for later subscribers", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        await bakePublish(broker, "kept", ["cyberchef/retain-on", "1", true]);

        assert.deepStrictEqual(await getRetained(broker, "cyberchef/retain-on"), {payload: "kept", retain: true});
    }),

    it("MQTT Publish: clears a retained message by retaining an empty one", async () => {
        const broker = await mosquitto.get();
        if (!broker) return;

        await bakePublish(broker, "kept", ["cyberchef/retain-clear", "1", true]);
        await bakePublish(broker, "", ["cyberchef/retain-clear", "1", true]);

        assert.strictEqual(await getRetained(broker, "cyberchef/retain-clear"), null);
    }),

    it("MQTT Publish: only runs when baked manually", () => {
        // A network side effect must not fire on every edit when Auto Bake is on
        assert.strictEqual(new MQTTPublish().manualBake, true);
    }),

    it("MQTT Publish: reports an unreachable broker", async () => {
        // Port 1 on localhost is closed, so this fails without needing a container
        await assertOperationError(
            new MQTTPublish().run(toArrayBuffer("x"), ["mqtt://127.0.0.1:1", "cyberchef/test"]),
            /Unable to connect to MQTT broker/
        );
    }),

    it("MQTT Publish: hides the password when it cannot connect", async () => {
        // Port 1 on localhost is closed, so this fails without needing a container
        for (const scheme of ["mqtt", "ws"]) {
            const broker = `${scheme}://alice:s3%40cret@127.0.0.1:1`;
            await assert.rejects(new MQTTPublish().run(toArrayBuffer("x"), [broker, "a/b"]), err => {
                const shown = `Unable to connect to MQTT broker ${scheme}://alice:****@127.0.0.1:1 - `;
                assert.ok(err.message.startsWith(shown), err.message);
                assert.ok(!err.message.includes("cret"), err.message);
                return true;
            });
        }
    }),

    it("MQTT Publish: rejects invalid broker URLs", async () => {
        const op = new MQTTPublish();
        for (const broker of ["", "not a url", "http://localhost:1883", "mqtt://"]) {
            await assertOperationError(op.run(toArrayBuffer("x"), [broker, "a/b"]), /Invalid MQTT broker URL/);
        }
    }),

    it("MQTT Publish: rejects invalid topic names", async () => {
        const op = new MQTTPublish();
        for (const topic of ["a/+/b", "a/#", "#", "a\u0000b"]) {
            await assertOperationError(op.run(toArrayBuffer("x"), ["mqtt://localhost:1883", topic]), /Invalid MQTT topic name/);
        }
    }),

    // Keep this last: it stops the shared broker container
    it("MQTT Publish: stops the broker", async () => {
        await mosquitto.stop();
    }),
]);

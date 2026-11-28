/**
 * Brokers and helpers shared by the MQTT operation tests.
 *
 * A real Eclipse Mosquitto broker is started with Testcontainers. Behaviour that
 * a real broker will not produce on demand is covered with a stand-in broker.
 *
 * @author Configured Things Ltd. [getconfigured@configuredthings.com]
 * @copyright Crown Copyright 2026
 * @license Apache-2.0
 */

import assert from "assert";
import net from "net";
import { GenericContainer, Wait } from "testcontainers";

const MOSQUITTO_IMAGE = "eclipse-mosquitto:2";
const MQTT_PORT = 1883;
const WS_PORT = 9001;
const MOSQUITTO_CONF = [
    `listener ${MQTT_PORT}`,
    "protocol mqtt",
    `listener ${WS_PORT}`,
    "protocol websockets",
    "allow_anonymous true",
    ""
].join("\n");
// Longer than the operations' timeouts, so a hang fails the test
const DEADLINE_MS = 15000;

/**
 * Manages a Mosquitto container to be shared by the tests in one file.
 *
 * `get` starts it on first use, and resolves to null if a container runtime is
 * unavailable, unless the MQTT_TESTS_REQUIRE_DOCKER environment variable is set,
 * in which case it rejects.
 *
 * @returns {{get: Function, stop: Function}}
 */
export function mosquittoBroker() {
    let brokerPromise = null;

    const get = () => {
        if (!brokerPromise) {
            brokerPromise = new GenericContainer(MOSQUITTO_IMAGE)
                .withExposedPorts(MQTT_PORT, WS_PORT)
                .withCopyContentToContainer([{
                    content: MOSQUITTO_CONF,
                    target: "/mosquitto/config/mosquitto.conf"
                }])
                .withWaitStrategy(Wait.forLogMessage(/mosquitto version .* running/))
                .start()
                .then(container => ({
                    container,
                    mqttUrl: `mqtt://${container.getHost()}:${container.getMappedPort(MQTT_PORT)}`,
                    wsUrl: `ws://${container.getHost()}:${container.getMappedPort(WS_PORT)}`
                }))
                .catch(err => {
                    if (process.env.MQTT_TESTS_REQUIRE_DOCKER) throw err;
                    console.warn(`\nSkipping MQTT broker tests, could not start ${MOSQUITTO_IMAGE}: ${err.message}`);
                    return null;
                });
        }
        return brokerPromise;
    };

    const stop = async () => {
        const broker = await get();
        if (broker) await broker.container.stop();
    };

    return {get, stop};
}

/**
 * Starts a stand-in broker which accepts connections but, unless a handler says
 * otherwise, never acknowledges anything or closes the connection.
 *
 * @param {Object} [handlers={}]
 * @param {Function} [handlers.onPublish] - Called with the socket and the PUBLISH packet
 * @param {Function} [handlers.onSubscribe] - Called with the socket and the SUBSCRIBE packet
 * @returns {Promise<{url: string, disconnected: Promise, stop: Function}>}
 */
export async function startStandInBroker({onPublish=() => {}, onSubscribe=() => {}}={}) {
    const sockets = new Set();
    let clientLeft;
    const disconnected = new Promise(resolve => {
        clientLeft = resolve;
    });

    const server = net.createServer({allowHalfOpen: true}, socket => {
        sockets.add(socket);
        socket.on("error", () => {});
        socket.on("end", clientLeft);
        socket.on("close", clientLeft);
        socket.on("data", data => {
            const packetType = data[0] >> 4;
            // Answer CONNECT with a successful CONNACK
            if (packetType === 1) socket.write(Buffer.from([0x20, 0x02, 0x00, 0x00]));
            if (packetType === 3) onPublish(socket, data);
            if (packetType === 8) onSubscribe(socket, data);
        });
    });
    await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));

    return {
        url: `mqtt://127.0.0.1:${server.address().port}`,
        disconnected,
        stop: () => {
            sockets.forEach(socket => socket.destroy());
            server.close();
        }
    };
}

/**
 * Rejects if the promise has not settled in time.
 *
 * @param {Promise} promise
 * @param {number} [ms=DEADLINE_MS]
 * @returns {Promise}
 */
export async function withDeadline(promise, ms=DEADLINE_MS) {
    let timer;
    const deadline = new Promise((resolve, reject) => {
        timer = setTimeout(() => reject(new Error(`Still waiting after ${ms}ms`)), ms);
    });
    try {
        return await Promise.race([promise, deadline]);
    } finally {
        clearTimeout(timer);
    }
}

/**
 * Copies a string (as UTF-8) or an array of byte values into a new ArrayBuffer,
 * the operations' input type.
 *
 * @param {string|number[]} data
 * @returns {ArrayBuffer}
 */
export function toArrayBuffer(data) {
    return Uint8Array.from(Buffer.from(data)).buffer;
}

/**
 * Asserts that the promise rejects with an OperationError matching the pattern.
 *
 * @param {Promise} promise
 * @param {RegExp} pattern
 */
export async function assertOperationError(promise, pattern) {
    await assert.rejects(promise, err => {
        assert.strictEqual(err.constructor.name, "OperationError");
        assert.match(err.message, pattern);
        return true;
    });
}

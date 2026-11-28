/**
 * Broker connection handling shared by the MQTT operations.
 *
 * @author Configured Things Ltd. [getconfigured@configuredthings.com]
 * @copyright Crown Copyright 2026
 * @license Apache-2.0
 */

import mqtt from "mqtt";

import OperationError from "../errors/OperationError.mjs";
import { isWebEnvironment, isWorkerEnvironment } from "../Utils.mjs";

const BROKER_PROTOCOLS = ["mqtt:", "mqtts:", "ws:", "wss:"];
const DISCONNECT_TIMEOUT_MS = 2000;

export const CONNECT_TIMEOUT_MS = 10000;
export const MAX_TOPIC_LENGTH = 65535;
export const QOS_LEVELS = ["0", "1", "2"];
export const DEFAULT_QOS_INDEX = 1;

/** Paragraphs about the broker URL, for operation descriptions */
export const BROKER_DESCRIPTION = [
    "The broker URL may use the <code>mqtt://</code>, <code>mqtts://</code>, <code>ws://</code> or <code>wss://</code> schemes, for example <code>ws://localhost:9001</code>. Browsers can only connect using the WebSocket schemes, and a page served over HTTPS will generally need <code>wss://</code>.",
    "<br><br>",
    "To log in, add the credentials to the URL, as in <code>wss://username:password@host:port</code>, and percent-encode any special characters. Passwords containing a colon are not supported. The password is hidden in error messages, but be aware that it is saved in the recipe and its link."
].join("\n");

/**
 * Hides any password in a broker URL so that it can be shown in a message. A
 * user name without a password is hidden too, as it may be a token.
 *
 * This works on the text, as a URL which cannot be parsed can still hold a
 * password. Everything before the last "@" is treated as the credentials.
 *
 * @param {string} broker
 * @returns {string}
 */
function redactBroker(broker) {
    return broker.replace(/^([a-z][a-z\d+.-]*:\/\/)?(.*)@/is, (match, scheme="", credentials) => {
        const colon = credentials.indexOf(":");
        const user = colon < 0 ? "" : credentials.slice(0, colon + 1);
        return `${scheme}${user}****@`;
    });
}

/**
 * Checks that the broker is a URL using a supported MQTT scheme.
 *
 * @param {string} broker
 * @throws {OperationError} if the broker URL is not valid
 */
function validateBroker(broker) {
    let url;
    try {
        url = new URL(broker);
    } catch (err) {
        throw new OperationError(`Invalid MQTT broker URL - ${redactBroker(broker)}`);
    }
    if (!BROKER_PROTOCOLS.includes(url.protocol) || !url.hostname) {
        throw new OperationError(`Invalid MQTT broker URL - ${redactBroker(broker)}. Use mqtt://, mqtts://, ws:// or wss://`);
    }
    if ((isWebEnvironment() || isWorkerEnvironment()) && !url.protocol.startsWith("ws")) {
        throw new OperationError(`Browsers cannot open ${url.protocol}// connections. Use a ws:// or wss:// URL for the broker's WebSocket listener`);
    }
}

/**
 * Opens a connection, rejecting if it fails or times out.
 *
 * mqtt.connectAsync is not used because in a browser a failed connection only
 * emits "close", never "error", so its promise would never settle.
 *
 * @param {string} broker
 * @returns {Promise<Object>} the connected MQTT client
 */
function openConnection(broker) {
    return new Promise((resolve, reject) => {
        const client = mqtt.connect(broker, {
            connectTimeout: CONNECT_TIMEOUT_MS,
            reconnectPeriod: 0
        });
        const timer = setTimeout(
            () => fail(new Error(`timed out after ${CONNECT_TIMEOUT_MS / 1000}s`)),
            CONNECT_TIMEOUT_MS
        );
        const onConnect = () => {
            cleanup();
            resolve(client);
        };
        const onError = err => fail(err);
        const onClose = () => fail(new Error("connection closed"));
        const cleanup = () => {
            clearTimeout(timer);
            client.removeListener("connect", onConnect);
            client.removeListener("error", onError);
            client.removeListener("close", onClose);
        };
        const fail = err => {
            cleanup();
            client.on("error", () => {});
            client.end(true);
            reject(err);
        };

        client.on("connect", onConnect);
        client.on("error", onError);
        client.on("close", onClose);
    });
}

/**
 * Validates the broker URL and connects to the broker.
 *
 * @param {string} broker
 * @returns {Promise<Object>} the connected MQTT client
 * @throws {OperationError} if the URL is not valid or the connection fails
 */
export async function connectToBroker(broker) {
    validateBroker(broker);
    try {
        return await openConnection(broker);
    } catch (err) {
        throw new OperationError(`Unable to connect to MQTT broker ${redactBroker(broker)} - ${err.message || err}`);
    }
}

/**
 * Disconnects from the broker. A graceful disconnect waits for the broker to
 * close the connection, so the connection is dropped if that takes too long.
 *
 * @param {Object} client - A connected MQTT client
 * @param {boolean} force - Drop the connection without waiting
 * @returns {Promise<void>}
 */
export function disconnect(client, force) {
    return new Promise(resolve => {
        const timer = setTimeout(() => {
            client.stream.destroy();
            resolve();
        }, DISCONNECT_TIMEOUT_MS);
        client.end(force, () => {
            clearTimeout(timer);
            resolve();
        });
    });
}

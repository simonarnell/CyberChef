/**
 * @author Configured Things Ltd. [getconfigured@configuredthings.com]
 * @copyright Crown Copyright 2026
 * @license Apache-2.0
 */

import Operation from "../Operation.mjs";
import OperationError from "../errors/OperationError.mjs";
import {
    BROKER_DESCRIPTION, CONNECT_TIMEOUT_MS, MAX_TOPIC_LENGTH, QOS_LEVELS, DEFAULT_QOS_INDEX,
    connectToBroker, disconnect
} from "../lib/MQTT.mjs";

const PUBLISH_TIMEOUT_MS = 10000;

/**
 * MQTT Publish operation
 */
class MQTTPublish extends Operation {

    /**
     * MQTTPublish constructor
     */
    constructor() {
        super();

        this.name = "MQTT Publish";
        this.module = "MQTT";
        this.description = [
            "Publishes the input as a message to an MQTT broker and passes the input through unchanged. The message payload is the exact bytes of the input, so binary data can be published.",
            "<br><br>",
            BROKER_DESCRIPTION,
            "<br><br>",
            "<code>QoS</code> sets how delivery to the broker is confirmed. With 0 the operation completes once the message is sent, without any acknowledgement. With 1 (the default) it waits for the broker to acknowledge the message, which may be delivered more than once. With 2 it uses a two step exchange so that the message is delivered exactly once within that connection, although not all brokers support it. Subscribers may receive the message at a lower QoS.",
            "<br><br>",
            "Tick <code>Retain</code> to have the broker keep the message and send it to future subscribers of the topic. Retaining an empty message clears it.",
            "<br><br>",
            `Connecting times out after ${CONNECT_TIMEOUT_MS / 1000} seconds, and publishing after ${PUBLISH_TIMEOUT_MS / 1000} seconds.`
        ].join("\n");
        this.infoURL = "https://wikipedia.org/wiki/MQTT";
        this.inputType = "ArrayBuffer";
        this.outputType = "ArrayBuffer";
        this.manualBake = true;
        this.args = [
            {
                name: "MQTT broker URL",
                type: "string",
                value: "",
                allowEmpty: false
            },
            {
                name: "Topic",
                type: "string",
                value: "",
                allowEmpty: false,
                maxLength: MAX_TOPIC_LENGTH
            },
            {
                name: "QoS",
                type: "option",
                value: QOS_LEVELS,
                defaultIndex: DEFAULT_QOS_INDEX
            },
            {
                name: "Retain",
                type: "boolean",
                value: false
            }
        ];
    }

    /**
     * @param {ArrayBuffer} input
     * @param {Object[]} args
     * @returns {ArrayBuffer}
     */
    async run(input, args) {
        const [broker, topic, qos, retain] = args;
        // A recipe may leave these out, in which case they arrive unset
        const options = {
            qos: Number(qos ?? QOS_LEVELS[DEFAULT_QOS_INDEX]),
            retain: Boolean(retain)
        };

        this.validateTopic(topic);

        const client = await connectToBroker(broker);

        let published = false;
        try {
            await this.publish(client, topic, Buffer.from(input), options);
            published = true;
        } catch (err) {
            throw new OperationError(`Unable to publish to MQTT topic ${topic} - ${err.message || err}`);
        } finally {
            // A graceful end waits for outstanding acknowledgements, so it has
            // to be forced if publishing failed
            await disconnect(client, !published);
        }

        return input;
    }

    /**
     * Publishes a message, rejecting if the connection fails or the broker does
     * not complete the exchange in time.
     *
     * publishAsync is not used on its own because it never settles if the broker
     * does not acknowledge the message or the connection closes first.
     *
     * @param {Object} client - A connected MQTT client
     * @param {string} topic
     * @param {Buffer} payload
     * @param {Object} options - The qos and retain publish options
     * @returns {Promise<void>}
     */
    publish(client, topic, payload, options) {
        return new Promise((resolve, reject) => {
            const timer = setTimeout(
                () => finish(new Error(`timed out after ${PUBLISH_TIMEOUT_MS / 1000}s`)),
                PUBLISH_TIMEOUT_MS
            );
            const onError = err => finish(err);
            const onClose = () => finish(new Error("connection closed"));
            const finish = err => {
                clearTimeout(timer);
                client.removeListener("close", onClose);
                client.removeListener("error", onError);
                // Errors while disconnecting do not change the outcome
                client.on("error", () => {});
                if (err) reject(err);
                else resolve();
            };

            client.on("error", onError);
            client.on("close", onClose);
            client.publish(topic, payload, options, err => finish(err));
        });
    }

    /**
     * Checks that the topic is a valid MQTT topic name. Unlike a topic filter,
     * a topic name must not contain wildcards.
     *
     * @param {string} topic
     * @throws {OperationError} if the topic name is not valid
     */
    validateTopic(topic) {
        if (/[+#\u0000]/.test(topic)) {
            throw new OperationError(`Invalid MQTT topic name - ${topic}`);
        }
    }
}

export default MQTTPublish;

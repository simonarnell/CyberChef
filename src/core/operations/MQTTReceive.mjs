/**
 * @author Configured Things Ltd. [getconfigured@configuredthings.com]
 * @copyright Crown Copyright 2026
 * @license Apache-2.0
 */

import Operation from "../Operation.mjs";
import OperationError from "../errors/OperationError.mjs";
import Utils from "../Utils.mjs";
import {
    BROKER_DESCRIPTION, CONNECT_TIMEOUT_MS, MAX_TOPIC_LENGTH, QOS_LEVELS, DEFAULT_QOS_INDEX,
    connectToBroker, disconnect
} from "../lib/MQTT.mjs";

const SUBSCRIBE_TIMEOUT_MS = 10000;
const MAX_MESSAGE_COUNT = 1000;
const MAX_TIMEOUT_SECONDS = 300;
const MAX_TOTAL_MIB = 10;
const DEFAULT_MESSAGE_COUNT = 1;
const DEFAULT_TIMEOUT_SECONDS = 10;
const OUTPUT_FORMATS = ["Raw", "Base64 lines"];

/**
 * MQTT Receive operation
 */
class MQTTReceive extends Operation {

    /**
     * MQTTReceive constructor
     */
    constructor() {
        super();

        this.name = "MQTT Receive";
        this.module = "MQTT";
        this.description = [
            "Waits for messages from an MQTT broker and outputs what it receives. The input is ignored, so this is normally the first operation in a recipe.",
            "<br><br>",
            BROKER_DESCRIPTION,
            "<br><br>",
            "The <code>Topic filter</code> may use wildcards: <code>sensors/+/temperature</code> matches any one level and <code>sensors/#</code> matches everything under <code>sensors</code>. <code>QoS</code> is the highest level at which the broker will deliver messages.",
            "<br><br>",
            "The operation completes once <code>Message count</code> messages have arrived. If the timeout passes first, it outputs those which have arrived, or reports an error if there are none. Only messages published while it is waiting are received, along with any retained messages, which arrive straight away. Use <code>Cancel</code> to stop waiting.",
            "<br><br>",
            `<code>Raw</code> outputs the exact bytes of a single message. <code>Base64 lines</code> outputs each message as a line of Base64, which can be split with Fork and decoded with From Base64. No more than ${MAX_TOTAL_MIB} MiB can be received in one bake.`,
            "<br><br>",
            `Connecting times out after ${CONNECT_TIMEOUT_MS / 1000} seconds, and subscribing after ${SUBSCRIBE_TIMEOUT_MS / 1000} seconds.`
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
                name: "Topic filter",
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
                name: "Message count",
                type: "number",
                value: DEFAULT_MESSAGE_COUNT,
                min: 1,
                max: MAX_MESSAGE_COUNT,
                integer: true
            },
            {
                name: "Timeout (seconds)",
                type: "number",
                value: DEFAULT_TIMEOUT_SECONDS,
                min: 1,
                max: MAX_TIMEOUT_SECONDS,
                integer: true
            },
            {
                name: "Output format",
                type: "option",
                value: OUTPUT_FORMATS
            }
        ];
    }

    /**
     * @param {ArrayBuffer} input
     * @param {Object[]} args
     * @returns {ArrayBuffer}
     */
    async run(input, args) {
        const [broker, topicFilter, qos, count, timeout, format] = args;
        // A recipe may leave these out, in which case they arrive unset
        const messageCount = count ?? DEFAULT_MESSAGE_COUNT;
        const outputFormat = format ?? OUTPUT_FORMATS[0];

        this.validateTopicFilter(topicFilter);
        if (outputFormat === "Raw" && messageCount > 1) {
            throw new OperationError("Raw output holds a single message. Choose Base64 lines to receive more than one.");
        }

        const client = await connectToBroker(broker);

        let messages;
        try {
            messages = await this.receive(client, topicFilter, {
                qos: Number(qos ?? QOS_LEVELS[DEFAULT_QOS_INDEX]),
                count: messageCount,
                timeout: timeout ?? DEFAULT_TIMEOUT_SECONDS
            });
        } finally {
            await disconnect(client, !messages);
        }

        if (outputFormat === "Raw") {
            return Uint8Array.from(messages[0]).buffer;
        }
        return Utils.strToArrayBuffer(messages.map(message => message.toString("base64")).join("\n"));
    }

    /**
     * Subscribes to the topic filter and collects messages until there are
     * enough of them or time runs out.
     *
     * @param {Object} client - A connected MQTT client
     * @param {string} topicFilter
     * @param {Object} options
     * @param {number} options.qos
     * @param {number} options.count - The number of messages wanted
     * @param {number} options.timeout - Seconds to wait once subscribed
     * @returns {Promise<Buffer[]>} at least one message payload
     * @throws {OperationError} if no message can be received
     */
    receive(client, topicFilter, {qos, count, timeout}) {
        return new Promise((resolve, reject) => {
            const messages = [];
            let size = 0;
            let subscribed = false;
            let finished = false;
            let timer = null;

            const finish = err => {
                finished = true;
                clearTimeout(timer);
                client.removeListener("message", onMessage);
                client.removeListener("close", onClose);
                client.removeListener("error", onError);
                // Errors while disconnecting do not change the outcome
                client.on("error", () => {});
                if (err) reject(err);
                else resolve(messages);
            };
            const fail = err => {
                const action = subscribed ? "receive from" : "subscribe to";
                finish(new OperationError(`Unable to ${action} MQTT topic ${topicFilter} - ${err.message || err}`));
            };
            const onError = err => fail(err);
            const onClose = () => fail(new Error("connection closed"));
            const onMessage = (topic, payload) => {
                size += payload.length;
                if (size > MAX_TOTAL_MIB * 1024 * 1024) {
                    finish(new OperationError(`Received more than ${MAX_TOTAL_MIB} MiB from ${topicFilter}`));
                    return;
                }
                messages.push(payload);
                if (messages.length === count) finish();
            };

            // Retained messages can arrive before the subscription is acknowledged
            client.on("message", onMessage);
            client.on("error", onError);
            client.on("close", onClose);
            timer = setTimeout(
                () => fail(new Error(`timed out after ${SUBSCRIBE_TIMEOUT_MS / 1000}s`)),
                SUBSCRIBE_TIMEOUT_MS
            );

            client.subscribe(topicFilter, {qos}, err => {
                if (finished) return;
                if (err) {
                    fail(err);
                    return;
                }
                subscribed = true;
                clearTimeout(timer);
                timer = setTimeout(() => {
                    finish(messages.length ?
                        undefined :
                        new OperationError(`No message received on ${topicFilter} within ${timeout}s`));
                }, timeout * 1000);
            });
        });
    }

    /**
     * Checks that the topic filter is valid. A wildcard must fill a whole level,
     * and the multi level wildcard may only be the last level.
     *
     * @param {string} topicFilter
     * @throws {OperationError} if the topic filter is not valid
     */
    validateTopicFilter(topicFilter) {
        const levels = topicFilter.split("/");
        const valid = !topicFilter.includes("\u0000") && levels.every((level, i) =>
            level === "+" ||
            (level === "#" && i === levels.length - 1) ||
            !/[+#]/.test(level)
        );
        if (!valid) {
            throw new OperationError(`Invalid MQTT topic filter - ${topicFilter}`);
        }
    }
}

export default MQTTReceive;

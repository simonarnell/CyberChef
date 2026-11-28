/**
 * MQTT Receive tests for argument validation and error handling.
 *
 * None of these reach a broker. Receiving from a real broker is covered by the
 * Mosquitto integration tests in tests/node/tests/MQTTReceive.mjs and
 * tests/browser/05_mqtt.js.
 *
 * @author Configured Things Ltd. [getconfigured@configuredthings.com]
 * @copyright Crown Copyright 2026
 * @license Apache-2.0
 */
import TestRegister from "../../lib/TestRegister.mjs";

const URL = "ws://localhost:9001";

/**
 * Builds a test that expects the operation to fail with the given message.
 *
 * @param {string} name
 * @param {Object} overrides - Arguments to change from a valid set
 * @param {string} expectedOutput
 * @returns {Object}
 */
function errorTest(name, overrides, expectedOutput) {
    const args = {broker: URL, filter: "a/b", qos: "1", count: 1, timeout: 10, format: "Raw", ...overrides};
    return {
        name: `MQTT Receive: ${name}`,
        input: "",
        expectedOutput,
        recipeConfig: [
            {
                op: "MQTT Receive",
                args: [args.broker, args.filter, args.qos, args.count, args.timeout, args.format]
            }
        ]
    };
}

TestRegister.addTests([
    errorTest("empty broker URL", {broker: ""}, "MQTT broker URL cannot be empty."),
    errorTest("broker URL that is not a URL", {broker: "not a url"}, "Invalid MQTT broker URL - not a url"),
    errorTest("empty topic filter", {filter: ""}, "Topic filter cannot be empty."),
    errorTest("topic filter over the maximum length", {filter: "a".repeat(65536)}, "Topic filter length cannot exceed 65535."),
    errorTest("multi level wildcard before the end", {filter: "a/#/b"}, "Invalid MQTT topic filter - a/#/b"),
    errorTest("multi level wildcard sharing a level", {filter: "a/b#"}, "Invalid MQTT topic filter - a/b#"),
    errorTest("single level wildcard sharing a level", {filter: "a+/b"}, "Invalid MQTT topic filter - a+/b"),
    errorTest("unsupported QoS", {qos: "3"}, "QoS must be one of the following: 0, 1, 2."),
    errorTest("message count of zero", {count: 0}, "Message count must be greater than or equal to 1."),
    errorTest("message count over the maximum", {count: 1001}, "Message count must be less than or equal to 1000."),
    errorTest("fractional message count", {count: 1.5}, "Message count must be an integer."),
    errorTest("timeout of zero", {timeout: 0}, "Timeout (seconds) must be greater than or equal to 1."),
    errorTest("timeout over the maximum", {timeout: 301}, "Timeout (seconds) must be less than or equal to 300."),
    errorTest("unsupported output format", {format: "Hex"}, "Output format must be one of the following: Raw, Base64 lines."),
    errorTest("raw output of several messages", {count: 2}, "Raw output holds a single message. Choose Base64 lines to receive more than one."),
    errorTest("redacts a URL which does not parse", {broker: "mqtt://alice:s3/cret@localhost"}, "Invalid MQTT broker URL - mqtt://alice:****@localhost"),
    errorTest("redacts a URL with an unsupported scheme", {broker: "http://alice:s3cret@localhost"}, "Invalid MQTT broker URL - http://alice:****@localhost. Use mqtt://, mqtts://, ws:// or wss://"),
    errorTest("redacts a URL with no scheme", {broker: "alice:s3cret@localhost:1883"}, "Invalid MQTT broker URL - alice:****@localhost:1883. Use mqtt://, mqtts://, ws:// or wss://"),
    errorTest("redacts a password containing @ and :", {broker: "http://alice:s3@cr:et@localhost"}, "Invalid MQTT broker URL - http://alice:****@localhost. Use mqtt://, mqtts://, ws:// or wss://"),
    errorTest("redacts a lone user name, which may be a token", {broker: "http://s3cret@localhost"}, "Invalid MQTT broker URL - http://****@localhost. Use mqtt://, mqtts://, ws:// or wss://")
]);

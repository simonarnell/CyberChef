/**
 * MQTT Publish tests for argument validation and error handling.
 *
 * None of these reach a broker. Publishing to a real broker is covered by the
 * Mosquitto integration tests in tests/node/tests/MQTTPublish.mjs and
 * tests/browser/05_mqtt.js.
 *
 * @author Configured Things Ltd. [getconfigured@configuredthings.com]
 * @copyright Crown Copyright 2026
 * @license Apache-2.0
 */
import TestRegister from "../../lib/TestRegister.mjs";

/**
 * Builds a test that expects the operation to fail with the given message.
 *
 * @param {string} name
 * @param {string[]} args
 * @param {string} expectedOutput
 * @returns {Object}
 */
function errorTest(name, args, expectedOutput) {
    return {
        name: `MQTT Publish: ${name}`,
        input: "message",
        expectedOutput,
        recipeConfig: [
            {
                op: "MQTT Publish",
                args
            }
        ]
    };
}

TestRegister.addTests([
    errorTest("empty broker URL", ["", "a/b"], "MQTT broker URL cannot be empty."),
    errorTest("empty topic", ["ws://localhost:9001", ""], "Topic cannot be empty."),
    errorTest("topic over the maximum length", ["ws://localhost:9001", "a".repeat(65536)], "Topic length cannot exceed 65535."),
    errorTest("broker URL that is not a URL", ["not a url", "a/b"], "Invalid MQTT broker URL - not a url"),
    errorTest("broker URL with an unsupported scheme", ["http://localhost:1883", "a/b"], "Invalid MQTT broker URL - http://localhost:1883. Use mqtt://, mqtts://, ws:// or wss://"),
    errorTest("broker URL without a host", ["mqtt://", "a/b"], "Invalid MQTT broker URL - mqtt://. Use mqtt://, mqtts://, ws:// or wss://"),
    errorTest("multi level wildcard in the topic", ["ws://localhost:9001", "a/#"], "Invalid MQTT topic name - a/#"),
    errorTest("single level wildcard in the topic", ["ws://localhost:9001", "a/+/b"], "Invalid MQTT topic name - a/+/b"),
    errorTest("unsupported QoS", ["ws://localhost:9001", "a/b", "3"], "QoS must be one of the following: 0, 1, 2."),
    errorTest("redacts a URL which does not parse", ["mqtt://alice:s3/cret@localhost", "a/b"], "Invalid MQTT broker URL - mqtt://alice:****@localhost"),
    errorTest("redacts a URL with an unsupported scheme", ["http://alice:s3cret@localhost", "a/b"], "Invalid MQTT broker URL - http://alice:****@localhost. Use mqtt://, mqtts://, ws:// or wss://"),
    errorTest("redacts a URL with no scheme", ["alice:s3cret@localhost:1883", "a/b"], "Invalid MQTT broker URL - alice:****@localhost:1883. Use mqtt://, mqtts://, ws:// or wss://"),
    errorTest("redacts a password containing @ and :", ["http://alice:s3@cr:et@localhost", "a/b"], "Invalid MQTT broker URL - http://alice:****@localhost. Use mqtt://, mqtts://, ws:// or wss://"),
    errorTest("redacts a lone user name, which may be a token", ["http://s3cret@localhost", "a/b"], "Invalid MQTT broker URL - http://****@localhost. Use mqtt://, mqtts://, ws:// or wss://")
]);

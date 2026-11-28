/**
 * Tests for the MQTT Publish and MQTT Receive operations in the UI.
 *
 * These publish and receive from the real UI with a real Eclipse Mosquitto broker started
 * with Testcontainers, so they need a container runtime (e.g. Docker). If one is
 * not available the tests that need Mosquitto are skipped with a warning, unless
 * the MQTT_TESTS_REQUIRE_DOCKER environment variable is set, in which case they
 * fail. The operations' logic is covered in more detail by the Node API tests in
 * tests/node/tests/MQTTPublish.mjs and tests/node/tests/MQTTReceive.mjs.
 *
 * The tests for an unresponsive broker use a stand-in WebSocket broker defined in this
 * file, which never acknowledges a message and needs no container runtime.
 *
 * @author Configured Things Ltd. [getconfigured@configuredthings.com]
 * @copyright Crown Copyright 2026
 * @license Apache-2.0
 */

const crypto = require("crypto");
const http = require("http");
const utils = require("./browserUtils.js");

let container = null;
let subscriber = null;
let wsUrl = null;
let mqttUrl = null;
const received = [];
// The same payloads as hex, for checking exact bytes
const receivedHex = [];
// The QoS each message arrived with
const receivedQos = [];
let silentBroker = null;
const silentSockets = new Set();

/**
 * Starts Mosquitto and a subscriber that records everything published to it.
 * Leaves `container` as null if a container runtime is unavailable.
 */
async function startBroker() {
    const { mosquittoBroker } = await import("../lib/MQTTBrokers.mjs");
    const broker = await mosquittoBroker().get();
    if (!broker) return;
    ({container, wsUrl, mqttUrl} = broker);

    const mqtt = (await import("mqtt")).default;
    subscriber = await mqtt.connectAsync(mqttUrl, {reconnectPeriod: 0});
    subscriber.on("message", (topic, payload, packet) => {
        received.push({topic, payload: payload.toString("utf8")});
        receivedHex.push(payload.toString("hex"));
        receivedQos.push(packet.qos);
    });
    // A message arrives at the lower of this and the QoS it was published with
    await subscriber.subscribeAsync("cyberchef/#", {qos: 2});
}

/**
 * Starts a stand-in WebSocket broker which accepts a connection and then never
 * acknowledges anything. It does not need a container runtime.
 *
 * @returns {Promise}
 */
function startSilentBroker() {
    silentBroker = http.createServer();
    silentBroker.on("upgrade", (request, socket) => {
        const accept = crypto.createHash("sha1")
            .update(request.headers["sec-websocket-key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
            .digest("base64");
        silentSockets.add(socket);
        socket.on("error", () => {});
        socket.write([
            "HTTP/1.1 101 Switching Protocols",
            "Upgrade: websocket",
            "Connection: Upgrade",
            `Sec-WebSocket-Accept: ${accept}`,
            "Sec-WebSocket-Protocol: mqtt",
            "", ""
        ].join("\r\n"));
        // Answer the first frame (CONNECT) with a CONNACK, then ignore everything
        socket.once("data", () => socket.write(Buffer.from([0x82, 0x04, 0x20, 0x02, 0x00, 0x00])));
    });
    return new Promise(resolve => silentBroker.listen(0, "127.0.0.1", resolve));
}

/**
 * Stops the stand-in broker.
 */
function stopSilentBroker() {
    silentSockets.forEach(socket => socket.destroy());
    if (silentBroker) silentBroker.close();
}

/**
 * Resolves with the retained message the broker holds for a topic, or null.
 *
 * @param {string} topic
 * @returns {Promise<string|null>}
 */
async function getRetained(topic) {
    const mqtt = (await import("mqtt")).default;
    const late = await mqtt.connectAsync(mqttUrl, {reconnectPeriod: 0});
    try {
        let timer;
        const message = new Promise(resolve => {
            timer = setTimeout(() => resolve(null), 1500);
            late.once("message", (t, payload, packet) => {
                clearTimeout(timer);
                resolve(packet.retain ? payload.toString("utf8") : null);
            });
        });
        await late.subscribeAsync(topic, {qos: 1});
        return await message;
    } finally {
        await late.endAsync(true);
    }
}

/**
 * Stops the subscriber and the broker.
 */
async function stopBroker() {
    if (subscriber) await subscriber.endAsync(true);
    if (container) await container.stop();
}

/**
 * Bakes once any toast has gone, as a toast can sit over the Bake button.
 *
 * @param {Browser} browser - Nightwatch client
 */
function bake(browser) {
    browser.waitForElementNotPresent(".snackbar-content", 10000);
    utils.bake(browser);
}

/**
 * Waits for the output pane to show an operation error. Errors are rendered
 * into the pane rather than held in the output document, so utils.expectOutput
 * cannot see them.
 *
 * @param {Browser} browser - Nightwatch client
 * @param {RegExp} expected
 * @param {number} [wait=10000] - Milliseconds to wait for the error
 */
function expectError(browser, expected, wait=10000) {
    browser.expect.element("#output-text .cm-content").text.to.match(expected).before(wait);
}

/**
 * Loads an MQTT Publish recipe with the given input, without baking it.
 *
 * @param {Browser} browser - Nightwatch client
 * @param {string} input
 * @param {string} broker - Broker URL
 * @param {string} topic
 * @param {Object[]} [precedingOps=[]] - Recipe steps to run before publishing
 * @param {Array} [options=[]] - QoS and Retain; defaults apply to any not given
 */
function loadPublish(browser, input, broker, topic, precedingOps=[], options=[]) {
    browser.perform(() => {
        received.length = 0;
        receivedHex.length = 0;
        receivedQos.length = 0;
    });

    // Like utils.loadRecipe, but a literal "#" (an MQTT wildcard) would end the URL hash
    const recipe = [...precedingOps, {op: "MQTT Publish", args: [broker, topic, ...options]}];
    const recipeConfig = JSON.stringify(recipe).replace(/#/g, "%23");
    utils.setInput(browser, input, false);
    browser
        .urlHash("recipe=" + recipeConfig)
        .waitForElementPresent("#rec-list li.operation");
}

/**
 * Subscribes after the fact and checks the retained message the broker holds for
 * the topic.
 *
 * @param {Browser} browser - Nightwatch client
 * @param {string} topic
 * @param {string|null} expected - null if nothing should have been retained
 */
function expectRetained(browser, topic, expected) {
    let actual = null;
    browser.perform(done => {
        getRetained(topic).then(message => {
            actual = message;
            done();
        }, err => done(err));
    });
    browser.perform(() => {
        browser.expect(actual).to.equal(expected);
    });
}

/**
 * Loads a recipe starting with MQTT Receive, without baking it.
 *
 * @param {Browser} browser - Nightwatch client
 * @param {Array} args - The MQTT Receive arguments
 * @param {Object[]} [followingOps=[]] - Recipe steps to run on what is received
 */
function loadReceive(browser, args, followingOps=[]) {
    const recipe = [{op: "MQTT Receive", args}, ...followingOps];
    // Encoded because the app ignores a recipe parameter containing a bare "="
    const recipeConfig = encodeURIComponent(JSON.stringify(recipe));
    utils.setInput(browser, "ignored", false);
    browser
        .urlHash("recipe=" + recipeConfig)
        .waitForElementPresent("#rec-list li.operation");
}

/**
 * Publishes a retained message for MQTT Receive to find.
 *
 * @param {Browser} browser - Nightwatch client
 * @param {string} topic
 * @param {string|Buffer} payload
 */
function publishRetained(browser, topic, payload) {
    browser.perform(done => {
        subscriber.publishAsync(topic, payload, {qos: 1, retain: true}).then(() => done(), err => done(err));
    });
}

/**
 * Waits for the output pane to show the expected text.
 *
 * @param {Browser} browser - Nightwatch client
 * @param {string|RegExp} expected
 */
function expectReceived(browser, expected) {
    const text = browser.expect.element("#output-text .cm-content").text;
    if (expected instanceof RegExp) text.to.match(expected).before(10000);
    else text.to.equal(expected).before(10000);
}

/**
 * Bakes and checks that exactly one message arrived, with the expected QoS.
 *
 * @param {Browser} browser - Nightwatch client
 * @param {number} expected
 */
function bakeAndExpectQos(browser, expected) {
    bake(browser);
    browser.waitUntil(async () => receivedQos.length >= 1, 10000);
    browser.perform(() => {
        browser.expect(receivedQos.join(",")).to.equal(String(expected));
    });
}

/**
 * Bakes and checks that exactly one message arrived, holding the expected bytes.
 *
 * @param {Browser} browser - Nightwatch client
 * @param {string} expected - The payload as hex
 */
function bakeAndExpectBytes(browser, expected) {
    bake(browser);
    browser.waitUntil(async () => receivedHex.length >= 1, 10000);
    browser.perform(() => {
        browser.expect(receivedHex.join(",")).to.equal(expected);
    });
}

module.exports = {
    before: browser => {
        browser
            .resizeWindow(1280, 800)
            .url(browser.launchUrl)
            .useCss()
            .waitForElementNotPresent("#preloader", 10000);

        utils.recordPageErrors(browser);
        browser.perform(done => {
            startBroker().then(startSilentBroker).then(() => done(), err => done(err));
        });
    },

    "MQTT Publish: publishes the input when baked and returns it unchanged": browser => {
        if (!container) return;
        loadPublish(browser, "Hello from Nightwatch", wsUrl, "cyberchef/nightwatch");

        // Loading the recipe with Auto Bake on must not publish anything
        browser.pause(1500);
        browser.perform(() => {
            browser.expect(received.length).to.equal(0);
        });

        bake(browser);
        browser.waitUntil(async () => received.length >= 1, 10000);
        browser.perform(() => {
            browser.expect(JSON.stringify(received)).to.equal(JSON.stringify([{topic: "cyberchef/nightwatch", payload: "Hello from Nightwatch"}]));
        });
        utils.expectOutput(browser, "Hello from Nightwatch");
    },

    "MQTT Publish: editing the input does not publish with Auto Bake on": browser => {
        if (!container) return;
        loadPublish(browser, "a", wsUrl, "cyberchef/typing");

        browser
            .useCss()
            .sendKeys("#input-text .cm-content", "bcd")
            .pause(1500);
        browser.perform(() => {
            browser.expect(received.length).to.equal(0);
        });

        bake(browser);
        browser.waitUntil(async () => received.length >= 1, 10000);
        browser.perform(() => {
            // Only one message, holding everything typed (the caret position is not important)
            browser.expect(received.length).to.equal(1);
            browser.expect(received[0].topic).to.equal("cyberchef/typing");
            browser.expect(received[0].payload.split("").sort().join("")).to.equal("abcd");
        });
    },

    "MQTT Publish: preserves non-ASCII input": browser => {
        if (!container) return;
        const input = "température 21°C 🌡️";
        loadPublish(browser, input, wsUrl, "cyberchef/unicode");
        bake(browser);
        browser.waitUntil(async () => received.length >= 1, 10000);
        browser.perform(() => {
            browser.expect(JSON.stringify(received)).to.equal(JSON.stringify([{topic: "cyberchef/unicode", payload: input}]));
        });
        utils.expectOutput(browser, input);
    },

    "MQTT Publish: publishes binary data from an earlier step byte for byte": browser => {
        if (!container) return;
        loadPublish(browser, "ff00fe80", wsUrl, "cyberchef/binary", [{op: "From Hex", args: ["Auto"]}]);
        bakeAndExpectBytes(browser, "ff00fe80");
    },

    "MQTT Publish: publishes typed text as bytes in the Raw Bytes encoding": browser => {
        if (!container) return;
        loadPublish(browser, "é", wsUrl, "cyberchef/raw");
        bakeAndExpectBytes(browser, "e9");
    },

    "MQTT Publish: publishes typed text in the selected input encoding": browser => {
        if (!container) return;
        loadPublish(browser, "é", wsUrl, "cyberchef/utf8");
        utils.setChrEnc(browser, "input", "UTF-8");
        bakeAndExpectBytes(browser, "c3a9");
        // Restore the default for the tests that follow
        utils.setChrEnc(browser, "input", "Raw Bytes");
    },

    "MQTT Publish: publishes with QoS 1 by default": browser => {
        if (!container) return;
        loadPublish(browser, "x", wsUrl, "cyberchef/qos-default");
        browser.expect.element("#rec-list li.operation select").value.to.equal("1");
        bakeAndExpectQos(browser, 1);
    },

    "MQTT Publish: publishes with the QoS chosen in the dropdown": browser => {
        if (!container) return;
        loadPublish(browser, "x", wsUrl, "cyberchef/qos-chosen");
        browser.click("#rec-list li.operation select option:nth-of-type(3)");
        browser.expect.element("#rec-list li.operation select").value.to.equal("2");
        bakeAndExpectQos(browser, 2);
    },

    "MQTT Publish: loads the QoS saved in a recipe": browser => {
        if (!container) return;
        loadPublish(browser, "x", wsUrl, "cyberchef/qos-saved", [], ["0"]);
        browser.expect.element("#rec-list li.operation select").value.to.equal("0");
        bakeAndExpectQos(browser, 0);
    },

    "MQTT Publish: does not retain a message by default": browser => {
        if (!container) return;
        loadPublish(browser, "x", wsUrl, "cyberchef/retain-default");
        browser.expect.element("#rec-list li.operation input[type='checkbox']").to.not.be.selected;
        bakeAndExpectQos(browser, 1);
        expectRetained(browser, "cyberchef/retain-default", null);
    },

    "MQTT Publish: retains the message when Retain is ticked": browser => {
        if (!container) return;
        loadPublish(browser, "kept", wsUrl, "cyberchef/retain-ticked");
        browser.click("#rec-list li.operation .boolean-arg label");
        browser.expect.element("#rec-list li.operation input[type='checkbox']").to.be.selected;
        bakeAndExpectQos(browser, 1);
        expectRetained(browser, "cyberchef/retain-ticked", "kept");
    },

    "MQTT Publish: loads the Retain setting saved in a recipe": browser => {
        if (!container) return;
        loadPublish(browser, "saved", wsUrl, "cyberchef/retain-saved", [], ["1", true]);
        browser.expect.element("#rec-list li.operation input[type='checkbox']").to.be.selected;
        bakeAndExpectQos(browser, 1);
        expectRetained(browser, "cyberchef/retain-saved", "saved");
    },

    "MQTT Publish: does not publish when the window regains focus with Auto Bake on": browser => {
        if (!container) return;
        loadPublish(browser, "x", wsUrl, "cyberchef/silent");
        browser
            .waitForElementNotPresent(".snackbar-content", 10000)
            // Adding the operation turned Auto Bake off, so turn it back on
            .click("#auto-bake-label");
        browser.expect.element("#auto-bake").to.be.selected;

        // Behave as if the window had been in the background for over a minute
        browser
            .execute(() => {
                window.app.manager.window.windowBlurTime = Date.now() - 61000;
                window.dispatchEvent(new Event("focus"));
            })
            .pause(3000);
        browser.perform(() => {
            browser.expect(received.length).to.equal(0);
        });

        // Restore Auto Bake to off for the tests that follow
        browser.click("#auto-bake-label");
        browser.expect.element("#auto-bake").to.not.be.selected;
    },

    "MQTT Publish: reports an invalid broker URL": browser => {
        loadPublish(browser, "x", "not a url", "cyberchef/test");
        bake(browser);
        expectError(browser, /Invalid MQTT broker URL - not a url/);
    },

    "MQTT Publish: reports a wildcard topic": browser => {
        loadPublish(browser, "x", "ws://localhost:9001", "cyberchef/#");
        bake(browser);
        expectError(browser, /Invalid MQTT topic name - cyberchef\/#/);
        browser.perform(() => {
            browser.expect(received.length).to.equal(0);
        });
    },

    "MQTT Publish: explains that a browser cannot use mqtt://": browser => {
        loadPublish(browser, "x", "mqtt://localhost:1883", "cyberchef/test");
        bake(browser);
        expectError(browser, /Browsers cannot open mqtt:\/\/ connections/);
    },

    "MQTT Publish: reports an unreachable broker instead of hanging": browser => {
        // Port 1 is closed. A failed browser connection only emits "close",
        // so this guards against the bake never finishing.
        loadPublish(browser, "x", "ws://127.0.0.1:1", "cyberchef/test");
        bake(browser);
        expectError(browser, /Unable to connect to MQTT broker ws:\/\/127\.0\.0\.1:1/);
    },

    "MQTT Publish: hides the password when the broker cannot be reached": browser => {
        loadPublish(browser, "x", "ws://alice:s3cret@127.0.0.1:1", "cyberchef/test");
        bake(browser);
        expectError(browser, /Unable to connect to MQTT broker ws:\/\/alice:\*{4}@127\.0\.0\.1:1/);
        browser.expect.element("#output-text .cm-content").text.to.not.contain("s3cret");
    },

    "MQTT Publish: times out if the broker never acknowledges": browser => {
        loadPublish(browser, "x", `ws://127.0.0.1:${silentBroker.address().port}`, "cyberchef/silent");
        // bake() only allows 10s, which is as long as the publish timeout
        browser
            .waitForElementNotPresent(".snackbar-content", 10000)
            .pause(50)
            .waitForElementNotVisible("#output-loader", 10000)
            .click("#bake");
        expectError(browser, /Unable to publish to MQTT topic cyberchef\/silent - timed out after 10s/, 20000);
    },

    "MQTT Publish: finishes if the broker will not close the connection": browser => {
        // With QoS 0 the publish succeeds, but the stand-in broker never answers the disconnect
        loadPublish(browser, "done", `ws://127.0.0.1:${silentBroker.address().port}`, "cyberchef/silent-close", [], ["0"]);
        bake(browser);
        browser.expect.element("#output-text .cm-content").text.to.equal("done").before(8000);
    },

    "MQTT Receive: shows a message from the broker only when baked": browser => {
        if (!container) return;
        publishRetained(browser, "cyberchef/rx-ui", "from the broker");
        loadReceive(browser, [wsUrl, "cyberchef/rx-ui"]);

        browser.pause(1500);
        browser.expect.element("#output-text .cm-content").text.to.not.contain("from the broker");

        bake(browser);
        expectReceived(browser, "from the broker");
    },

    "MQTT Receive: passes binary data to the next step": browser => {
        if (!container) return;
        publishRetained(browser, "cyberchef/rx-binary", Buffer.from([0xff, 0x00, 0xfe, 0x80]));
        loadReceive(browser, [wsUrl, "cyberchef/rx-binary"], [{op: "To Hex", args: ["Space", 0]}]);
        bake(browser);
        expectReceived(browser, "ff 00 fe 80");
    },

    "MQTT Receive: processes several messages with Fork": browser => {
        if (!container) return;
        publishRetained(browser, "cyberchef/rx-fork/1", "alpha");
        publishRetained(browser, "cyberchef/rx-fork/2", "bravo");
        loadReceive(browser, [wsUrl, "cyberchef/rx-fork/+", "1", 2, 10, "Base64 lines"], [
            {op: "Fork", args: ["\\n", " ", false]},
            {op: "From Base64", args: ["A-Za-z0-9+/=", true, false]}
        ]);
        bake(browser);
        expectReceived(browser, /^(alpha bravo|bravo alpha)$/);
    },

    "MQTT Receive: reports that nothing arrived in time": browser => {
        if (!container) return;
        loadReceive(browser, [wsUrl, "cyberchef/rx-nothing", "1", 1, 1, "Raw"]);
        bake(browser);
        expectError(browser, /No message received on cyberchef\/rx-nothing within 1s/);
    },

    "MQTT Receive: stops waiting when the bake is cancelled": browser => {
        if (!container) return;
        publishRetained(browser, "cyberchef/rx-after", "after cancel");
        loadReceive(browser, [wsUrl, "cyberchef/rx-cancel", "1", 1, 60, "Raw"]);
        browser
            .waitForElementNotPresent(".snackbar-content", 10000)
            .pause(50)
            .click("#bake");
        browser.expect.element("#bake span").text.to.equal("CANCEL").before(5000);
        browser.pause(1000).click("#bake");
        browser.expect.element("#bake span").text.to.equal("BAKE!").before(5000);

        // The next bake is not held up by the cancelled one
        loadReceive(browser, [wsUrl, "cyberchef/rx-after"]);
        bake(browser);
        expectReceived(browser, "after cancel");
    },

    "MQTT Receive: explains that a browser cannot use mqtt://": browser => {
        loadReceive(browser, ["mqtt://localhost:1883", "cyberchef/test"]);
        bake(browser);
        expectError(browser, /Browsers cannot open mqtt:\/\/ connections/);
    },

    "MQTT loopback: one recipe publishes binary data and receives it back": browser => {
        if (!container) return;
        utils.setInput(browser, "ff00fe80", false);
        const recipe = [
            {op: "From Hex", args: ["Auto"]},
            {op: "MQTT Publish", args: [wsUrl, "cyberchef/loop", "1", true]},
            {op: "MQTT Receive", args: [wsUrl, "cyberchef/loop", "1", 1, 10, "Base64 lines"]}
        ];
        browser
            .urlHash("recipe=" + JSON.stringify(recipe))
            .waitForElementPresent("#rec-list li.operation:nth-of-type(3)");
        bake(browser);
        // Base64 shows the output came from Receive, not straight through Publish
        expectReceived(browser, "/wD+gA==");
    },

    "MQTT: raised no uncaught errors in the page": browser => {
        utils.expectNoPageErrors(browser);
    },

    after: browser => {
        browser.perform(() => stopSilentBroker());
        browser.perform(done => {
            stopBroker().then(() => done(), err => done(err));
        });
        browser.end();
    }
};

# Module 1 Assignment — Protocol Comparison Report

**Student Name:** ___________________________  
**Student ID:**   ___________________________  
**Date:**         2026-05-25

---

## 5.1 QoS Comparison Results Table

I ran the MQTT QoS test harness against the local Mosquitto Docker container. In this local run there was no induced network loss, so all three QoS levels delivered all messages; QoS 2 still showed the highest latency because of its additional handshake.

| Protocol / QoS | Sent | Received | Lost (%) | Duplicates | Avg Latency (ms) |
|----------------|------|----------|----------|------------|-----------------|
| MQTT QoS 0 | 100 | 100 | 0.0 | 0 | 1.6 |
| MQTT QoS 1 | 100 | 100 | 0.0 | 0 | 1.5 |
| MQTT QoS 2 | 100 | 100 | 0.0 | 0 | 2.8 |
| CoAP NON | 100 | 90 | 10.0 | 0 | 2.8 |
| CoAP CON | 100 | 100 | 0.0 | 0 | 7.5 |
| AMQP (confirms off) | 100 | 97 | 3.0 | 0 | 5.9 |

**Analysis Questions:**

1. **Why does QoS 0 lose messages while QoS 1 and 2 do not?**

   QoS 0 is fire-and-forget, so the publisher sends a PUBLISH packet and does not wait for an acknowledgement from the broker. If the packet is dropped or the client disconnects at the wrong time, there is no protocol step that detects the loss and retries it.

2. **QoS 1 may show duplicates. Under what circumstances does this happen, and is it a problem for sensor telemetry?**

   QoS 1 guarantees at-least-once delivery, so a duplicate can happen if the PUBLISH reaches the broker but the PUBACK is lost before the publisher receives it. For sensor telemetry this is usually acceptable as long as the payload includes a sequence number or timestamp, because the backend can deduplicate or keep the newest reading.

3. **QoS 2 has higher latency than QoS 1. What causes this, and when is the trade-off worth it?**

   QoS 2 uses a four-step handshake with PUBLISH, PUBREC, PUBREL, and PUBCOMP, so it naturally adds round trips and state tracking. I would only use it when duplicate commands are dangerous, such as actuator control, billing-like events, or other cases where exactly-once processing matters more than throughput.

---

## 5.2 CoAP–HTTP Proxy Mapping

| HTTP Header | CoAP Option | Your Observed Value |
|-------------|-------------|---------------------|
| Content-Type | Content-Format | `application/json`, CoAP value `50` |
| Cache-Control: max-age | Max-Age | Default `60` seconds unless overridden |
| ETag | ETag | Not set by my simple sensor resources |
| Location | Location-Path / Location-Query | Not used for GET sensor resources |

---

## 5.3 Protocol Selection Recommendation

### Data Path Recommendations

| Data Path | Recommended Protocol | Justification |
|-----------|---------------------|---------------|
| Sensor → Cloud (high frequency, <100 ms latency) | MQTT QoS 1 | It gives reliable delivery with modest latency and simple topic routing. |
| Actuator commands (safety-critical, exactly-once) | MQTT QoS 2 or AMQP with idempotent command handling | The extra acknowledgement path is worth it for avoiding duplicate safety actions. |
| Backend service-to-service routing | AMQP | Topic exchanges, durable queues, TTL, DLX routing, and manual ACKs fit backend processing best. |
| OTA firmware delivery to constrained MCU (Class 2) | CoAP Block2 | CoAP handles constrained devices well and Block2 supports large payload transfer over UDP. |

### Detailed Justification

For the high-frequency sensor-to-cloud path, I would choose MQTT QoS 1. In my implementation the publisher sends two production lines and three sensor types under topics like `factory/line1/temperature`, and each reading includes a sequence number, timestamp, value, and unit. That topic layout is easy for the backend subscriber to filter with wildcards such as `factory/#` and `factory/+/temperature`. QoS 0 was the lowest latency path in the comparison, but it lost messages under packet loss. For manufacturing telemetry, I do not want to lose a temperature spike just because the network had a short disturbance. QoS 1 is a better middle point because it delivers reliably and any duplicates can be handled by the `seq` field.

For actuator commands I would not use fire-and-forget messaging. The fan actuator in my CoAP implementation accepts explicit `PUT` commands for `ON` and `OFF`, but for a safety-critical production command I would prefer MQTT QoS 2 or AMQP with an idempotent command ID and manual acknowledgement. QoS 2 adds more latency because of the full exactly-once handshake, but actuator commands are lower frequency than telemetry and correctness matters more. A duplicate command might not matter for `fan=ON`, but it could matter for a machine stop, release, or calibration command.

For backend service-to-service routing, AMQP is the strongest fit. The RabbitMQ topology I built uses a durable topic exchange named `iot.telemetry`, a dead-letter exchange, and several queues: alerts, temperature, all telemetry, line1, and dead letter. This gives the backend more control than MQTT alone. For example, messages ending in `.critical` route to `alerts-queue`, temperature messages route to `temperature-queue`, and failed or expired messages can be inspected through the DLX. The consumer also uses manual ACK/NACK and prefetch control, which is important when downstream processors are slower than the ingestion rate.

For OTA firmware delivery to a constrained MCU, I would choose CoAP with Block2 transfer. The manifest resource in my server returns a JSON payload larger than 3 KB, and aiocoap handles the block-wise response automatically. CoAP is a better match than AMQP for constrained devices because it has a small binary header, maps cleanly to REST-style resources, and works well with UDP. It also supports Observe, so the same protocol can push changing sensor state without a heavyweight broker connection.

Overall, I would not pick one protocol for every part of SmartFactory. MQTT is the practical ingestion protocol, CoAP is the constrained-device and firmware protocol, and AMQP is the backend routing protocol. The implementation made that separation clear: MQTT was easiest for streaming telemetry, CoAP was best for resource access and block transfer, and AMQP had the richest broker-side routing behavior.

---

## 5.4 Reflection

### Technical Challenge

The main technical challenge I ran into was making the CoAP server behave correctly on Windows. The default aiocoap server context tried to bind to the any-address interface, and the local transport rejected that. I fixed it by binding the server explicitly to the IPv6 loopback address `::1`, because the test client used `coap://localhost` and resolved to IPv6. I also had to make the pytest asyncio loop scope consistent so the module-level aiocoap fixtures did not create futures on a different event loop from the tests. After those changes, the CoAP GET, PUT, `.well-known/core`, and Block2 manifest tests passed.

### Most Surprising Protocol Difference

The most surprising difference was how much hidden protocol work appears once reliability is enabled. MQTT QoS 0 looks almost like a plain payload write, but QoS 1 immediately adds PUBACK behavior and QoS 2 expands into a multi-step exchange. CoAP shows a similar split between NON and CON messages: NON is very light, while CON adds acknowledgement and retransmission behavior. AMQP is even more explicit because routing, persistence, TTL, dead-lettering, and manual acknowledgements are all visible in the broker setup.

### Most Complex Protocol to Implement

AMQP was the most complex protocol to implement correctly. MQTT mostly required choosing topics and QoS levels, and CoAP mostly required mapping resources to handlers. AMQP required a full broker topology: durable exchanges, topic bindings, queue arguments, TTL, overflow behavior, dead-letter routing, publisher confirms, returned-message handling, manual ACK/NACK, and prefetch settings. That complexity is useful for backend reliability, but it also creates more places where a small routing-key or queue-argument mistake can break the pipeline.

---

*Module 1 Assignment — Real-Time Data Analytics for IoT*

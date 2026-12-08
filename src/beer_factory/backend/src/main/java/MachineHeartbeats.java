import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.concurrent.ConcurrentLinkedQueue;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

public final class MachineHeartbeats implements AutoCloseable {
    /** Machines publish on "register" until they have joined Kafka, then on "heartbeat".
     *  The scheduler answers a register with an accept on "accept/<NAME>".
     *  An operator (the dashboard) publishes "stop BOILING-0" or "resume BOILING-0" on "control". */
    public static final String HEARTBEAT_TOPIC = "heartbeat";
    public static final String REGISTER_TOPIC = "register";
    public static final String ACCEPT_TOPIC_PREFIX = "accept/";
    public static final String CONTROL_TOPIC = "control";

    private record Observation(byte[] payload, Instant receivedAt, long receivedAtNanos, boolean register) {
    }

    private final ConcurrentLinkedQueue<Observation> inbox = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<String> controls = new ConcurrentLinkedQueue<>();
    private MqttClient client;

    public static String decode(byte[] payload) {
        if (payload.length != 36) {
            System.err.printf("MQTT: heartbeat of %d bytes ignored (expected 36)%n", payload.length);
            return "";
        }
        int length = 0;
        while (length < 31 && payload[4 + length] != 0)
            length++;
        return new String(payload, 4, length, StandardCharsets.US_ASCII);
    }

    public void receive(byte[] payload, Instant receivedAt, long receivedAtNanos) {
        receive(payload, receivedAt, receivedAtNanos, false);
    }

    public void receive(byte[] payload, Instant receivedAt, long receivedAtNanos, boolean register) {
        inbox.add(new Observation(payload, receivedAt, receivedAtNanos, register));
    }

    /** An operator command, e.g. "stop BOILING-0". */
    public void receiveControl(String command) {
        controls.add(command);
    }

    public void poll(SchedulerRecovery recovery, SchedulerStore store) {
        String command;
        while ((command = controls.poll()) != null)
            control(recovery, command.trim());
        Observation observation;
        while ((observation = inbox.poll()) != null) {
            String name = decode(observation.payload());
            if (name.isEmpty())
                continue;
            if (observation.register()) {
                if (recovery.register(name))
                    accept(name);
                continue;
            }
            recovery.heartbeat(name, observation.receivedAtNanos());
            store.heartbeat(name, observation.receivedAt());
        }
        recovery.poll(System.nanoTime());
    }

    private static void control(SchedulerRecovery recovery, String command) {
        String[] words = command.split("\\s+");
        if (words.length != 2) {
            System.err.println("operator: ignored \"" + command + "\" (expected \"stop|resume <NAME>\")");
            return;
        }
        recovery.requestControl(words[0].toLowerCase(), words[1]).whenComplete((view, error) -> {
            if (error == null)
                System.out.printf("operator: %s %s -> %s%n", words[0], words[1], view.status());
            else
                System.err.printf("operator: %s %s refused: %s%n", words[0], words[1], error.getMessage());
        });
    }

    public void connect() {
        try {
            client = new MqttClient(BackendConfig.env("MQTT_URI", "tcp://localhost:1883"),
                    "brewery-scheduler-hb", new MemoryPersistence());
            client.setCallback(new MqttCallback() {
                @Override
                public void connectionLost(Throwable cause) {
                    System.err.println("MQTT: connection lost, heartbeats disabled");
                }

                @Override
                public void messageArrived(String topic, MqttMessage message) {
                    if (CONTROL_TOPIC.equals(topic))
                        receiveControl(new String(message.getPayload(), StandardCharsets.US_ASCII));
                    else
                        receive(message.getPayload(), Instant.now(), System.nanoTime(),
                                REGISTER_TOPIC.equals(topic));
                }

                @Override
                public void deliveryComplete(IMqttDeliveryToken token) {
                }
            });
            MqttConnectOptions options = new MqttConnectOptions();
            options.setCleanSession(true);
            options.setKeepAliveInterval(60);
            options.setConnectionTimeout(3);
            options.setUserName(BackendConfig.env("MQTT_USERNAME", "admin"));
            options.setPassword(BackendConfig.env("MQTT_PASSWORD", "admin123").toCharArray());
            client.connect(options);
            client.subscribe(new String[] { HEARTBEAT_TOPIC, REGISTER_TOPIC, CONTROL_TOPIC },
                    new int[] { 0, 0, 1 });
        } catch (Exception ex) {
            System.err.println("MQTT unavailable, running without heartbeats: " + ex.getMessage());
            close();
        }
    }

    /** Lets the machine join Kafka. QoS 1: the machine subscribed before registering. */
    public void accept(String name) {
        if (client == null)
            return;
        try {
            client.publish(ACCEPT_TOPIC_PREFIX + name, new byte[] { 1 }, 1, false);
        } catch (Exception ex) {
            System.err.println("MQTT: accept for " + name + " failed: " + ex.getMessage());
        }
    }

    @Override
    public void close() {
        if (client == null)
            return;
        try {
            if (client.isConnected())
                client.disconnect();
            client.close();
        } catch (Exception ex) {
            System.err.println("MQTT close failed: " + ex.getMessage());
        }
        client = null;
    }
}

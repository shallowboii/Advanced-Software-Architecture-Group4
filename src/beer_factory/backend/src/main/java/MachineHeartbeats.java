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
    private record Observation(byte[] payload, Instant receivedAt, long receivedAtNanos) {
    }

    private final ConcurrentLinkedQueue<Observation> inbox = new ConcurrentLinkedQueue<>();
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
        inbox.add(new Observation(payload, receivedAt, receivedAtNanos));
    }

    public void poll(SchedulerRecovery recovery, SchedulerStore store) {
        Observation observation;
        while ((observation = inbox.poll()) != null) {
            String name = decode(observation.payload());
            if (name.isEmpty())
                continue;
            recovery.heartbeat(name, observation.receivedAtNanos());
            store.heartbeat(name, observation.receivedAt());
        }
        recovery.poll(System.nanoTime());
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
                    receive(message.getPayload(), Instant.now(), System.nanoTime());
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
            client.subscribe("heartbeat", 0);
        } catch (Exception ex) {
            System.err.println("MQTT unavailable, running without heartbeats: " + ex.getMessage());
            close();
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

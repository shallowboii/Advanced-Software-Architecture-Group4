package recovery;

import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import infra.Wire;
import plant.MachineId;

public final class PendingMachineCommand {
    public enum Type {
        STOP, FLUSH
    }

    public static final long RETRY_INTERVAL_NS = 5_000_000_000L;
    private final Type type;
    private final String id = "control-" + UUID.randomUUID();
    private Future<RecordMetadata> delivery;
    private RecordMetadata sent;
    private ConsumerRecord<String, byte[]> reply;
    private Long lastAttempt;

    public PendingMachineCommand(Type type) {
        this.type = type;
    }

    public void send(Producer<String, byte[]> producer, String prefix, MachineId machine, long now) {
        if (acknowledged() || delivery != null)
            return;
        if (sent != null && type == Type.FLUSH)
            return; // A delivered FLUSH waits for IDLE.
        if (lastAttempt != null && now - lastAttempt < RETRY_INTERVAL_NS)
            return;
        lastAttempt = now;
        sent = null;
        reply = null;
        try {
            byte[] payload = type == Type.STOP
                    ? Wire.encodeStop(machine.type(), machine.id(), id)
                    : Wire.encodeFlush(machine.type(), machine.id(), id);
            delivery = producer.send(new ProducerRecord<>(prefix + "machine." + machine.type(),
                    String.valueOf(machine.id()), payload));
            System.out.printf("control: %s %s sent%n", machine.name(), type);
        } catch (RuntimeException ex) {
            System.err.printf("control: %s %s failed; will retry: %s%n", machine.name(), type, ex);
        }
    }

    public void accept(Wire.Msg message, ConsumerRecord<String, byte[]> record) {
        accept(message.type(), message.messageId(), record);
    }

    public void accept(String status, String messageId, ConsumerRecord<String, byte[]> record) {
        String expected = type == Type.STOP ? "STOP_ACK" : "IDLE";
        if ((delivery != null || sent != null) && status.equals(expected)
                && (type != Type.STOP || messageId.equals(id)))
            reply = record;
    }

    public boolean acknowledged() {
        updateDelivery();
        return sent != null && reply != null && reply.topic().equals(sent.topic())
                && reply.partition() == sent.partition() && reply.offset() > sent.offset();
    }

    private void updateDelivery() {
        if (delivery == null || !delivery.isDone())
            return;
        try {
            sent = delivery.get();
        } catch (ExecutionException ex) {
            System.err.printf("control: %s delivery failed; will retry: %s%n", type, ex.getCause());
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        } finally {
            delivery = null;
        }
    }
}

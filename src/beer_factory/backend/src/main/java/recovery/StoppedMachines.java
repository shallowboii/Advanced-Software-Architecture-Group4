package recovery;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;

import infra.Wire;
import plant.MachineId;

public final class StoppedMachines {
    public record View(String machineType, int machineId, String status) {
    }

    private final Set<MachineId> stopped = new LinkedHashSet<>();
    private final Map<MachineId, PendingMachineCommand> pending = new LinkedHashMap<>();
    private final RedisMachineSet store;
    private final Consumer<MachineId> interruptBatch;
    private volatile List<View> snapshot = List.of();

    public StoppedMachines(RedisMachineSet store, Consumer<MachineId> interruptBatch) {
        this.store = store;
        this.interruptBatch = interruptBatch;
    }

    public void restore() {
        Set<MachineId> saved = store.load();
        stopped.clear();
        pending.clear();
        for (MachineId machine : saved) {
            stopped.add(machine);
            pending.put(machine, new PendingMachineCommand(PendingMachineCommand.Type.STOP));
        }
        refresh();
    }

    public View stop(MachineId machine) {
        if (!stopped.contains(machine)) {
            store.add(machine);
            stopped.add(machine);
            pending.put(machine, new PendingMachineCommand(PendingMachineCommand.Type.STOP));
            interruptBatch.accept(machine);
            refresh();
        }
        return view(machine);
    }

    public View resume(MachineId machine, HeartbeatMonitor monitor) {
        if (stopped.contains(machine)) {
            if (pending.containsKey(machine) || !monitor.alive(machine)
                    || !monitor.available(machine.type(), machine.id()))
                throw new IllegalStateException("Wait for STOP_ACK, a live heartbeat and any pending FLUSH");
            store.remove(machine);
            stopped.remove(machine);
            refresh();
        }
        return new View(machine.type(), machine.id(), "ENABLED");
    }

    public void acknowledge(MachineId machine, Wire.Msg message, ConsumerRecord<String, byte[]> record) {
        PendingMachineCommand command = pending.get(machine);
        if (command == null)
            return; // Ignore old ACKs after confirmation or resume.
        command.accept(message, record);
        if (command.acknowledged()) {
            System.out.printf("control: %s STOP_ACK received; stopped%n", machine.name());
            pending.remove(machine);
            refresh();
        }
    }

    public void poll(Producer<String, byte[]> producer, String prefix, long now) {
        boolean changed = false;
        var iterator = pending.entrySet().iterator();
        while (iterator.hasNext()) {
            var entry = iterator.next();
            if (entry.getValue().acknowledged()) {
                iterator.remove();
                changed = true;
            } else
                entry.getValue().send(producer, prefix, entry.getKey(), now);
        }
        if (changed)
            refresh();
    }

    public boolean contains(MachineId machine) {
        return stopped.contains(machine);
    }

    /** STOPPING or STOPPED, or null if the machine is not stopped. Scheduler thread only. */
    public String status(MachineId machine) {
        return stopped.contains(machine) ? view(machine).status() : null;
    }

    public boolean any() {
        return !stopped.isEmpty();
    }

    public List<View> snapshot() {
        return snapshot;
    }

    private View view(MachineId machine) {
        return new View(machine.type(), machine.id(), pending.containsKey(machine) ? "STOPPING" : "STOPPED");
    }

    private void refresh() {
        List<View> views = new ArrayList<>();
        for (MachineId machine : stopped)
            views.add(view(machine));
        snapshot = List.copyOf(views);
    }
}

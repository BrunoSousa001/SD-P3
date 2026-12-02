package tpf;

import java.util.*;
import java.util.function.Consumer;

public final class ReplicaRegistry {

    private final Map<String, HeartbeatMonitor> monitores = new LinkedHashMap<>();
    private final Map<String, Set<String>> inventarios = new LinkedHashMap<>();
    private final Set<String> removidas = new HashSet<>();
    private final Consumer<String> logger;

    public ReplicaRegistry() {
        this(evento -> {});
    }

    public ReplicaRegistry(Consumer<String> logger) {
        this.logger = (logger != null) ? logger : (e -> {});
    }

    /**
     * Regista uma réplica conhecida no arranque (a partir de replicas.txt), inicialmente MORTA até enviar HB.
     */
    public synchronized void registarConhecida(String replicaId) {
        if (removidas.contains(replicaId)) return;
        monitores.computeIfAbsent(replicaId, HeartbeatMonitor::new);
    }

    public synchronized void onHeartbeat(String replicaId, long usados, long quota) {
        onHeartbeat(replicaId, usados, quota, System.currentTimeMillis());
    }

    /**
     * Atualiza os dados reportados no último HB e passa a réplica a VIVA.
     */
    public synchronized void onHeartbeat(String replicaId, long usados, long quota, long agora) {
        if (removidas.contains(replicaId)) return;

        HeartbeatMonitor monitor = monitores.get(replicaId);
        if (monitor == null) {
            monitor = new HeartbeatMonitor(replicaId, HeartbeatMonitor.Estado.MORTA, usados, quota, agora);
            monitores.put(replicaId, monitor);
        }

        HeartbeatMonitor.Estado anterior = monitor.onHeartbeat(usados, quota, agora);
        if (anterior != HeartbeatMonitor.Estado.VIVA) {
            logger.accept("ESTADO " + replicaId + " " + anterior + " -> " + HeartbeatMonitor.Estado.VIVA);
        }
    }

    /**
     * Regista o inventário enviado por uma réplica após estabelecer ligação.
     */
    public synchronized void onInventario(String replicaId, Collection<String> chunkIds) {
        if (removidas.contains(replicaId)) return;
        Set<String> inv = new LinkedHashSet<>();
        if (chunkIds != null) {
            for (String c : chunkIds) {
                if (c != null && !c.isBlank()) {
                    inv.add(c.trim());
                }
            }
        }
        inventarios.put(replicaId, inv);
    }

    public synchronized Set<String> getInventario(String replicaId) {
        Set<String> inv = inventarios.get(replicaId);
        return (inv == null) ? Collections.emptySet() : Collections.unmodifiableSet(new LinkedHashSet<>(inv));
    }

    /**
     * Aplica SUSPEITA_MS e MORTA_MS a cada réplica e regista transições ESTADO <id> <antigo> -> <novo>.
     */
    public synchronized void atualizarEstados(long agora) {
        for (HeartbeatMonitor monitor : monitores.values()) {
            HeartbeatMonitor.Estado anterior = monitor.atualizarEstado(agora);
            HeartbeatMonitor.Estado novo = monitor.getEstado();
            if (anterior != novo) {
                logger.accept("ESTADO " + monitor.getReplicaId() + " " + anterior + " -> " + novo);
            }
        }
    }

    /**
     * Constrói os candidatos a partir das réplicas que não estão MORTA,
     * chama Placement.choose e soma tamanho às reservas de cada escolhida,
     * tudo dentro de uma única secção sincronizada.
     */
    public synchronized List<String> reserveAndChoose(String chunkId,
                                                      long tamanho,
                                                      int count,
                                                      Set<String> exclude) {
        Map<String, Long> candidatas = new LinkedHashMap<>();
        for (HeartbeatMonitor monitor : monitores.values()) {
            String id = monitor.getReplicaId();
            if (removidas.contains(id)) continue;
            if (monitor.getEstado() != HeartbeatMonitor.Estado.MORTA) {
                candidatas.put(id, monitor.getEspacoLivre());
            }
        }

        List<String> escolhidas = Placement.choose(chunkId, tamanho, count, candidatas, exclude);
        for (String id : escolhidas) {
            HeartbeatMonitor monitor = monitores.get(id);
            if (monitor != null) {
                monitor.reservar(tamanho);
            }
        }
        return escolhidas;
    }

    /**
     * Ao receber um ACK válido, passa tamanho de reservados para usados.
     */
    public synchronized void confirmarReserva(String replicaId, long tamanho) {
        HeartbeatMonitor monitor = monitores.get(replicaId);
        if (monitor != null) {
            monitor.confirmarReserva(tamanho);
        }
    }

    /**
     * Ao expirar ACK_TIMEOUT_MS, retira tamanho de reservados.
     */
    public synchronized void libertar(String replicaId, long tamanho) {
        HeartbeatMonitor monitor = monitores.get(replicaId);
        if (monitor != null) {
            monitor.libertarReserva(tamanho);
        }
    }

    /**
     * Exclui uma réplica da colocação (usado por /replica-remover).
     */
    public synchronized void remover(String replicaId) {
        removidas.add(replicaId);
        monitores.remove(replicaId);
        inventarios.remove(replicaId);
    }

    public synchronized void permitirNovamente(String replicaId) {
        removidas.remove(replicaId);
    }

    public synchronized HeartbeatMonitor getMonitor(String replicaId) {
        return monitores.get(replicaId);
    }

    public synchronized List<HeartbeatMonitor> listarMonitores() {
        return new ArrayList<>(monitores.values());
    }
}

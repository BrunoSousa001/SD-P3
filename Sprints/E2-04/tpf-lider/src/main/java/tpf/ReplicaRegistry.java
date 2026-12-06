package tpf;

import java.util.*;
import java.util.function.Consumer;

/**
 * Registo central de réplicas no líder.
 *
 * Concorrência:
 * - Todos os métodos são {@code synchronized} no monitor do próprio {@code ReplicaRegistry}.
 * - Nunca realiza operações de rede nem adquire locks do {@link Catalog} enquanto detém o monitor.
 */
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

    public synchronized void registarConhecida(String replicaId) {
        if (removidas.contains(replicaId)) return;
        monitores.computeIfAbsent(replicaId, HeartbeatMonitor::new);
    }

    public synchronized void onHeartbeat(String replicaId, long usados, long quota) {
        onHeartbeat(replicaId, usados, quota, 0L, System.currentTimeMillis(), System.currentTimeMillis());
    }

    public synchronized void onHeartbeat(String replicaId,
                                         long usados,
                                         long quota,
                                         long versaoManifesto,
                                         long tsEnvio,
                                         long agora) {
        if (removidas.contains(replicaId)) return;

        HeartbeatMonitor monitor = monitores.get(replicaId);
        if (monitor == null) {
            monitor = new HeartbeatMonitor(replicaId, HeartbeatMonitor.Estado.MORTA, usados, quota, 0L);
            monitores.put(replicaId, monitor);
        }

        HeartbeatMonitor.Estado anterior = monitor.onHeartbeat(usados, quota, versaoManifesto, tsEnvio, agora);
        if (anterior != HeartbeatMonitor.Estado.VIVA) {
            logger.accept("ESTADO;" + replicaId + ";" + anterior + "->" + HeartbeatMonitor.Estado.VIVA);
        }
    }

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

    /**
     * Verifica se a réplica estava MORTA (ou teve transição MORTA -> VIVA pendente de registo de REGRESSO)
     * e consome o marcador para evitar registos duplicados.
     */
    public synchronized boolean verificarEConsumirRegresso(String replicaId) {
        HeartbeatMonitor monitor = monitores.get(replicaId);
        if (monitor == null) return false;
        if (monitor.getEstado() == HeartbeatMonitor.Estado.MORTA && monitor.getUltimoHb() > 0L) {
            return true;
        }
        return monitor.consumirRegressoPendente();
    }

    public synchronized Set<String> getInventario(String replicaId) {
        Set<String> inv = inventarios.get(replicaId);
        return (inv == null) ? Collections.emptySet() : Collections.unmodifiableSet(new LinkedHashSet<>(inv));
    }

    /**
     * Avalia SUSPEITA_MS e MORTA_MS em todas as réplicas e regista eventos SUSPEITA / MORTA.
     */
    public synchronized void atualizarEstados(long agora) {
        for (HeartbeatMonitor monitor : monitores.values()) {
            HeartbeatMonitor.Estado anterior = monitor.atualizarEstado(agora);
            HeartbeatMonitor.Estado novo = monitor.getEstado();
            if (anterior != novo) {
                if (novo == HeartbeatMonitor.Estado.SUSPEITA) {
                    logger.accept("SUSPEITA;" + monitor.getReplicaId());
                } else if (novo == HeartbeatMonitor.Estado.MORTA) {
                    logger.accept("MORTA;" + monitor.getReplicaId());
                } else {
                    logger.accept("ESTADO;" + monitor.getReplicaId() + ";" + anterior + "->" + novo);
                }
            }
        }
    }

    /**
     * Indica se as cópias de uma réplica contam para o fator de replicação R.
     * Normalmente conta VIVA e SUSPEITA; com a Falha 4 ativa, conta apenas VIVA.
     */
    public synchronized boolean isContabilizadaParaR(String replicaId) {
        if (removidas.contains(replicaId)) return false;
        HeartbeatMonitor m = monitores.get(replicaId);
        if (m == null) return false;
        if (Wire.isFalhaSoViva()) {
            return m.getEstado() == HeartbeatMonitor.Estado.VIVA;
        }
        return m.getEstado() == HeartbeatMonitor.Estado.VIVA
                || m.getEstado() == HeartbeatMonitor.Estado.SUSPEITA;
    }

    public synchronized boolean isNaoMorta(String replicaId) {
        if (removidas.contains(replicaId)) return false;
        HeartbeatMonitor m = monitores.get(replicaId);
        return m != null && m.getEstado() != HeartbeatMonitor.Estado.MORTA;
    }

    public synchronized HeartbeatMonitor.Estado getEstado(String replicaId) {
        HeartbeatMonitor m = monitores.get(replicaId);
        return (m == null) ? HeartbeatMonitor.Estado.MORTA : m.getEstado();
    }

    public synchronized long getEspacoLivre(String replicaId) {
        HeartbeatMonitor m = monitores.get(replicaId);
        return (m == null) ? 0L : m.getEspacoLivre();
    }

    public synchronized List<String> getReplicasVivas() {
        List<String> vivas = new ArrayList<>();
        for (HeartbeatMonitor m : monitores.values()) {
            if (!removidas.contains(m.getReplicaId()) && m.getEstado() == HeartbeatMonitor.Estado.VIVA) {
                vivas.add(m.getReplicaId());
            }
        }
        return vivas;
    }

    /**
     * Ordena as réplicas candidatas (não MORTA) pelo tempo de resposta dos últimos heartbeats.
     */
    public synchronized List<String> ordenarPorTempoResposta(Collection<String> candidatas) {
        List<HeartbeatMonitor> elegiveis = new ArrayList<>();
        for (String id : candidatas) {
            if (removidas.contains(id)) continue;
            HeartbeatMonitor m = monitores.get(id);
            if (m != null && m.getEstado() != HeartbeatMonitor.Estado.MORTA) {
                elegiveis.add(m);
            }
        }
        elegiveis.sort((a, b) -> {
            // VIVA antes de SUSPEITA
            int cmpEstado = Integer.compare(
                    a.getEstado() == HeartbeatMonitor.Estado.VIVA ? 0 : 1,
                    b.getEstado() == HeartbeatMonitor.Estado.VIVA ? 0 : 1);
            if (cmpEstado != 0) return cmpEstado;
            // Menor tempo de resposta médio nos últimos HBs primeiro
            int cmpLat = Double.compare(a.getLatenciaMediaMs(), b.getLatenciaMediaMs());
            if (cmpLat != 0) return cmpLat;
            // HB mais recente primeiro
            int cmpRec = Long.compare(b.getUltimoHb(), a.getUltimoHb());
            if (cmpRec != 0) return cmpRec;
            return a.getReplicaId().compareTo(b.getReplicaId());
        });
        List<String> out = new ArrayList<>(elegiveis.size());
        for (HeartbeatMonitor m : elegiveis) {
            out.add(m.getReplicaId());
        }
        return out;
    }

    /**
     * Escolhe até {@code count} réplicas e reserva logo {@code tamanho} bytes atomicamente.
     * Com a Falha 1 ativa ({@link Wire#isFalhaSemReserva()}), não reserva espaço em voo.
     */
    public synchronized List<String> reserveAndChoose(String chunkId,
                                                      long tamanho,
                                                      int count,
                                                      Set<String> exclude) {
        Map<String, Long> candidatas = new LinkedHashMap<>();
        for (HeartbeatMonitor monitor : monitores.values()) {
            String id = monitor.getReplicaId();
            if (removidas.contains(id)) continue;
            if (isContabilizadaParaR(id)) {
                candidatas.put(id, monitor.getEspacoLivre());
            }
        }

        List<String> escolhidas = Placement.choose(chunkId, tamanho, count, candidatas, exclude);

        if (!Wire.isFalhaSemReserva()) {
            for (String id : escolhidas) {
                HeartbeatMonitor monitor = monitores.get(id);
                if (monitor != null) {
                    monitor.reservar(tamanho);
                }
            }
        }
        return escolhidas;
    }

    public synchronized void confirmarReserva(String replicaId, long tamanho) {
        HeartbeatMonitor monitor = monitores.get(replicaId);
        if (monitor != null) {
            monitor.confirmarReserva(tamanho);
        }
    }

    public synchronized void libertar(String replicaId, long tamanho) {
        HeartbeatMonitor monitor = monitores.get(replicaId);
        if (monitor != null) {
            monitor.libertarReserva(tamanho);
        }
    }

    public synchronized void registarRemocao(String replicaId, long tamanho) {
        HeartbeatMonitor monitor = monitores.get(replicaId);
        if (monitor != null) {
            monitor.descontarRemocao(tamanho);
        }
    }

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

package rep03;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Líder da partição k. Cada atribuição de número de sequência é um EVENTO e é o líder
 * (e só o líder) que regista tempo lógico: relógio de Lamport (L) e relógio vetorial (V).
 *
 * Uso: PartitionLeader <k> <N> [endereço] [api]
 */
public class PartitionLeader {

    // Falhas deliberadas do ensaio 8 (todas desligadas por omissão; ver README)
    private static final boolean FALHA_SEM_MERGE       = Boolean.getBoolean("falha.semMerge");        // V[k]++ sem merge com V_msg
    private static final boolean FALHA_SEM_LAMPORT_MSG = Boolean.getBoolean("falha.semLamportMsg");   // L = L + 1, ignora L_msg
    private static final boolean FALHA_REINICIO_ZERO   = Boolean.getBoolean("falha.reinicioZero");    // arranca com L = 0 e V = 0

    private final int k;
    private final int n;
    private final String host;
    private final int porto;
    private final Partitioner partitioner;
    private final RecordFile file;
    private final IpfsPubSub ipfs;

    // Monitor único que protege seq, L, V, o append e a leitura de seq pelo servidor TCP.
    private final Object lock = new Object();
    private long seq;
    private long lamport;
    private VectorClock vector;

    public PartitionLeader(int k, int n, String host, String api) {
        this.k = k;
        this.n = n;
        this.host = host;
        this.porto = Wire.PORTO_BASE + k;
        this.partitioner = new Partitioner(n);
        this.file = new RecordFile("lider-p" + k + ".txt");
        this.ipfs = new IpfsPubSub(api);
        this.vector = new VectorClock(n);
    }

    public static void main(String[] args) {
        int k = args.length > 0 ? Integer.parseInt(args[0]) : 0;
        int n = args.length > 1 ? Integer.parseInt(args[1]) : 1;
        String host = args.length > 2 ? args[2] : "127.0.0.1";
        String api = args.length > 3 ? args[3] : "http://127.0.0.1:5001/api/v0";

        PartitionLeader leader = new PartitionLeader(k, n, host, api);
        try {
            leader.arranque();
        } catch (Exception e) {
            System.out.println("Erro no arranque do líder: " + e.getMessage());
            return;
        }
        leader.iniciarEntrada();
        leader.servirRecuperacao();   // bloqueia na thread principal
    }

    // ---------------------------------------------------------------- arranque

    // L, V e seq são retomados a partir da ÚLTIMA linha de lider-p<k>.txt
    void arranque() throws IOException {
        SensorRecord ult = file.last();
        synchronized (lock) {
            if (ult == null) {
                seq = 0;
                lamport = 0;
                vector = new VectorClock(n);
            } else if (FALHA_REINICIO_ZERO) {
                // FALHA 3: a numeração continua, mas os relógios recomeçam a zero
                seq = ult.getSeq();
                lamport = 0;
                vector = new VectorClock(n);
            } else {
                VectorClock v = VectorClock.parse(ult.getVector().toString(), n); // valida a dimensão
                seq = ult.getSeq();
                lamport = ult.getLamport();
                vector = v;
                if (vector.get(k) != seq) {
                    System.out.println("AVISO: último registo com V[" + k + "]=" + vector.get(k) + " != seq=" + seq);
                }
            }
            System.out.println("Líder p" + k + " pronto. Recuperação TCP em " + host + ":" + porto
                    + ", seq inicial=" + seq + ", L inicial=" + lamport + ", V inicial=" + vector);
        }
    }

    // ---------------------------------------------------------------- atividade 1: entrada (IPFS)

    void iniciarEntrada() {
        Thread entrada = new Thread(() -> {
            try {
                System.out.println("Líder p" + k + " à escuta no tópico " + Wire.topicIn(k));
                ipfs.subscribe(Wire.topicIn(k), this::onIn);
            } catch (Exception e) {
                System.out.println("Erro na thread de entrada: " + e.getMessage());
            }
        }, "entrada-p" + k);
        entrada.setDaemon(true);
        entrada.start();
    }

    // Processa uma mensagem IN: cria um evento, carimba-o, grava-o e propaga-o.
    void onIn(String line) {
        try {
            if (!Wire.type(line).equals("IN")) {
                System.out.println("REJEITADO: " + line);
                return;
            }
            String[] f = Wire.body(line).split(";");
            if (f.length != 4) {
                System.out.println("REJEITADO: " + line);
                return;
            }
            String sensor = f[0];
            double temp = Double.parseDouble(f[1]);
            long lMsg = Long.parseLong(f[2]);
            VectorClock vMsg = VectorClock.parse(f[3], n);   // rejeita vetores de dimensão diferente de N

            int partEsperada = partitioner.of(sensor);
            if (partEsperada != k) {
                System.out.println("PARTIÇÃO ERRADA: " + sensor + " pertence a p" + partEsperada);
                return;
            }

            SensorRecord r;
            // ÚNICA secção sincronizada: relógios + seq + verificação + append.
            synchronized (lock) {
                long novoL = FALHA_SEM_LAMPORT_MSG ? lamport + 1 : Math.max(lamport, lMsg) + 1;   // regra de Lamport

                VectorClock novoV = vector.copy();
                if (!FALHA_SEM_MERGE) {
                    novoV.merge(vMsg);                                                            // V[i] = max(V[i], Vmsg[i])
                }
                novoV.tick(k);                                                                    // V[k] = V[k] + 1

                long novoSeq = seq + 1;
                if (novoV.get(k) != novoSeq) {                                                    // invariante V[k] == seq
                    if (!FALHA_REINICIO_ZERO) {
                        System.out.println("INVARIANTE VIOLADA: V[" + k + "]=" + novoV.get(k) + " != seq=" + novoSeq
                                + " (mensagem rejeitada): " + line);
                        return;
                    }
                    System.out.println("AVISO (falha injetada): V[" + k + "]=" + novoV.get(k) + " != seq=" + novoSeq);
                }

                r = SensorRecord.now(novoSeq, sensor, temp, novoL, novoV.copy());
                file.append(r);                      // se falhar, o estado em memória não é alterado

                seq = novoSeq;
                lamport = novoL;
                vector = novoV;
            }

            System.out.println("EVENTO: seq=" + r.getSeq() + " L=" + r.getLamport() + " V=" + r.getVector());
            publicarReg(r);
        } catch (Exception e) {
            System.out.println("REJEITADO: " + line + " (" + e.getMessage() + ")");
        }
    }

    // Propaga o registo (com L e V) às réplicas e ao processador.
    private void publicarReg(SensorRecord r) throws IOException, InterruptedException {
        ipfs.publish(Wire.topicData(k), Wire.reg(host, porto, r));
        System.out.println("Registado e publicado p" + k + ": " + r.toLine());
    }

    // ---------------------------------------------------------------- atividade 2: recuperação por TCP

    void servirRecuperacao() {
        try (ServerSocket server = new ServerSocket(porto)) {
            while (true) {
                try (Socket s = server.accept();
                     BufferedReader in = new BufferedReader(
                             new InputStreamReader(s.getInputStream(), StandardCharsets.UTF_8));
                     PrintWriter out = new PrintWriter(
                             new OutputStreamWriter(s.getOutputStream(), StandardCharsets.UTF_8), true)) {

                    s.setSoTimeout(Wire.T_TCP_MS);
                    String pedido = in.readLine();
                    if (pedido == null) continue;

                    String[] parts = pedido.trim().split("\\s+");
                    if (parts.length != 3 || !parts[0].equalsIgnoreCase("PEDIDO")) {
                        out.println("ERRO Pedido inválido");
                        continue;
                    }

                    long de = Long.parseLong(parts[1]);
                    long ate = Long.parseLong(parts[2]);

                    if (de > ate || de < 1) {
                        out.println("ERRO Intervalo inválido");
                        continue;
                    }

                    long limiteMax;
                    synchronized (lock) {
                        limiteMax = seq;
                    }
                    if (ate > limiteMax) {
                        ate = limiteMax;
                    }

                    // os registos seguem com os carimbos (formato seq;sensor;temperatura;instante;L;V)
                    List<SensorRecord> lista = file.range(de, ate);
                    for (SensorRecord r : lista) {
                        out.println(r.toLine());
                    }
                    out.println("FIM");

                    System.out.println("RECUPERAÇÃO: " + de + ".." + ate + " para "
                            + s.getRemoteSocketAddress() + " (" + lista.size() + " registos)");

                } catch (IOException | RuntimeException e) {
                    System.out.println("Recuperação interrompida: " + e.getMessage());
                }
            }
        } catch (IOException e) {
            System.out.println("Erro no ServerSocket TCP: " + e.getMessage());
        }
    }
}

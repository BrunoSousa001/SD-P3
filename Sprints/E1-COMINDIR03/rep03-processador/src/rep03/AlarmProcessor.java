package rep03;

import java.util.HashSet;
import java.util.Set;

/**
 * Processador de alarmes: o único processo que LÊ uma partição e ESCREVE noutra, criando assim
 * dependências causais entre partições. Não gera eventos próprios (não tem seq): apenas transporta,
 * nas mensagens IN, o conhecimento causal que acumulou.
 *
 * Uso: AlarmProcessor <N> [api]
 */
public class AlarmProcessor {

    // FALHA 4 (ensaio 8): publica a referência do vetor partilhado em vez de uma cópia.
    // O atraso simula o intervalo entre a captura e a serialização, para a corrida ser reproduzível.
    private static final boolean FALHA_SEM_COPY = Boolean.getBoolean("falha.semCopy");
    private static final long ATRASO_FALHA_MS = Long.getLong("falha.atrasoMs", 50L);

    private final int n;
    private final Partitioner partitioner;
    private final IpfsPubSub ipfs;

    // Lp, Vp e vistos são partilhados pelas N threads de subscrição: protegidos por 'lock'.
    private final Object lock = new Object();
    private long lp = 0;
    private final VectorClock vp;
    private final Set<String> vistos = new HashSet<>();

    public AlarmProcessor(int n, String api) {
        this.n = n;
        this.partitioner = new Partitioner(n);
        this.ipfs = new IpfsPubSub(api);
        this.vp = new VectorClock(n);
    }

    public static void main(String[] args) {
        int n = args.length > 0 ? Integer.parseInt(args[0]) : 1;
        String api = args.length > 1 ? args[1] : "http://127.0.0.1:5001/api/v0";
        AlarmProcessor p = new AlarmProcessor(n, api);

        System.out.println("Processador de alarmes pronto (N=" + n + ", limiar=" + Wire.LIMIAR_ALARME + ")");
        for (int k = 0; k < n; k++) {
            final int part = k;
            new Thread(() -> {
                try {
                    System.out.println("Processador à escuta no tópico " + Wire.topicData(part));
                    p.ipfs.subscribe(Wire.topicData(part), line -> p.onReg(part, line));
                } catch (Exception e) {
                    System.out.println("Erro na subscrição de p" + part + ": " + e.getMessage());
                }
            }, "processador-p" + k).start();
        }
    }

    // Trata um REG recebido da partição k.
    void onReg(int k, String line) {
        try {
            String[] reg = Wire.regParts(line);
            SensorRecord rec = SensorRecord.fromLine(reg[2], n);

            if (rec.getSensorId().startsWith("ALARM-")) {
                return;                                     // sem alarmes sobre alarmes
            }

            long lSnap = 0;
            VectorClock vSnap = null;
            boolean alarme;
            synchronized (lock) {
                if (!vistos.add(k + "#" + rec.getSeq())) {
                    return;                                 // duplicado (mesma partição e mesmo seq)
                }
                // acumula o conhecimento causal de TODOS os registos recebidos
                lp = Math.max(lp, rec.getLamport());
                vp.merge(rec.getVector());

                alarme = rec.getTemperature() >= Wire.LIMIAR_ALARME;
                if (alarme) {
                    lSnap = lp;
                    vSnap = FALHA_SEM_COPY ? vp : vp.copy(); // copy(): o vetor publicado não muda depois
                }
            }
            if (alarme) {
                publicarAlarme(k, rec, lSnap, vSnap);
            }
        } catch (Exception e) {
            System.out.println("REJEITADO: " + line + " (" + e.getMessage() + ")");
        }
    }

    // Publica IN;ALARM-<sensor>;<temp>;<Lp>;<Vp> na partição de "ALARM-<sensor>".
    private void publicarAlarme(int k, SensorRecord rec, long lSnap, VectorClock vSnap) throws Exception {
        String sensorAlarme = "ALARM-" + rec.getSensorId();
        int j = partitioner.of(sensorAlarme);

        if (FALHA_SEM_COPY) {
            Thread.sleep(ATRASO_FALHA_MS);                  // outra thread pode alterar vSnap entretanto
        }
        ipfs.publish(Wire.topicIn(j), Wire.in(sensorAlarme, rec.getTemperature(), lSnap, vSnap));
        System.out.println("ALARME: " + rec.getSensorId() + " p" + k + "#" + rec.getSeq() + " → p" + j
                + " (Lp=" + lSnap + ", Vp=" + vSnap + ")");
    }
}

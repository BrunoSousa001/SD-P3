package rep03;

import java.util.Random;
import java.util.Scanner;

/**
 * Produtor: injeta leituras de sensores. NÃO observa nenhum registo, por isso não transporta
 * conhecimento causal: envia sempre L = 0 e V = (0,...,0).
 *
 * Uso: Producer <N> [api]
 */
public class Producer {

    private final int n;
    private final Partitioner partitioner;
    private final IpfsPubSub ipfs;
    private final Random rnd = new Random();

    public Producer(int n, String api) {
        this.n = n;
        this.partitioner = new Partitioner(n);
        this.ipfs = new IpfsPubSub(api);
    }

    // envia uma leitura ao líder da sua partição; devolve a partição
    int enviar(String sensor, double temp) throws Exception {
        int k = partitioner.of(sensor);
        ipfs.publish(Wire.topicIn(k), Wire.in(sensor, temp, 0L, new VectorClock(n)));
        return k;
    }

    // rajada de total leituras; se quente, 80% vêm de S01 (chave quente)
    void rajada(int total, int sMax, boolean quente) throws Exception {
        int[] porParticao = new int[n];
        long t0 = System.currentTimeMillis();
        for (int i = 0; i < total; i++) {
            String sensor;
            if (quente && rnd.nextDouble() < 0.8) {
                sensor = "S01";
            } else if (quente) {
                sensor = String.format("S%02d", sMax > 1 ? 2 + rnd.nextInt(sMax - 1) : 1);
            } else {
                sensor = String.format("S%02d", 1 + rnd.nextInt(sMax));
            }
            double temp = 15.0 + rnd.nextDouble() * 15.0;
            porParticao[enviar(sensor, Math.round(temp * 10.0) / 10.0)]++;
        }
        long t1 = System.currentTimeMillis();
        System.out.println((quente ? "Rajada-quente" : "Rajada") + " concluída em " + (t1 - t0)
                + " ms (t0=" + t0 + ", t1=" + t1 + ")");
        for (int k = 0; k < n; k++) {
            System.out.println("  p" + k + ": " + porParticao[k] + " leituras");
        }
    }

    public static void main(String[] args) {
        int n = args.length > 0 ? Integer.parseInt(args[0]) : 1;
        String api = args.length > 1 ? args[1] : "http://127.0.0.1:5001/api/v0";
        Producer p = new Producer(n, api);

        System.out.println("Produtor pronto (N=" + n + "). Comandos: <sensor> <temp> | rajada <n> <s> | rajada-quente <n> <s> | 'sair'");

        try (Scanner sc = new Scanner(System.in)) {
            while (true) {
                System.out.print("> ");
                System.out.flush();
                if (!sc.hasNextLine()) break;
                String line = sc.nextLine().trim();
                if (line.equalsIgnoreCase("sair")) break;
                if (line.isBlank()) continue;

                String[] t = line.split("\\s+");
                try {
                    if (t[0].equalsIgnoreCase("rajada") || t[0].equalsIgnoreCase("rajada-quente")) {
                        if (t.length != 3) {
                            System.out.println("Uso: " + t[0] + " <n> <s>");
                            continue;
                        }
                        p.rajada(Integer.parseInt(t[1]), Integer.parseInt(t[2]), t[0].equalsIgnoreCase("rajada-quente"));
                        continue;
                    }

                    if (t.length != 2) {
                        System.out.println("Formato inválido. Use: <sensor> <temp>");
                        continue;
                    }
                    double temp;
                    try {
                        temp = Double.parseDouble(t[1]);
                    } catch (NumberFormatException e) {
                        System.out.println("Temperatura inválida: " + t[1]);
                        continue;
                    }
                    int k = p.enviar(t[0], temp);
                    System.out.println("Enviado para p" + k + " (" + Wire.topicIn(k) + "): "
                            + Wire.in(t[0], temp, 0L, new VectorClock(n)));
                } catch (Exception e) {
                    System.out.println("Erro no produtor: " + e.getMessage());
                }
            }
        }
    }
}

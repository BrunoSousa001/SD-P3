package rep03;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/**
 * Verificador a posteriori. Lê lider-p0.txt ... lider-p<N-1>.txt de uma pasta e produz a evidência do CA3.
 *
 * Uso: CausalCheck <N> <pasta> [escritas-replica-<id>.txt]
 *
 * Escreve na pasta: vista-lamport.txt (registos por (L, k)) e relatorio-causal.txt.
 * Código de saída: 0 se não encontrar violações; 2 caso contrário.
 */
public class CausalCheck {

    /** Um evento = um registo de um ficheiro de líder, com a partição k a que pertence. */
    public static final class Ev {
        public final int k;
        public final SensorRecord r;
        Ev(int k, SensorRecord r) { this.k = k; this.r = r; }
        String id() { return "p" + k + "#" + r.getSeq(); }
    }

    /** Contadores da análise (públicos para poderem ser verificados por testes). */
    public static final class Resultado {
        public int n;
        public int[] registosPorParticao;
        public int totalRegistos;
        public int alarmes;
        public int linhasInvalidas;
        public int violacoesVkSeq;               // linhas com V[k] != seq
        public long paresEntreParticoes;
        public long causais;                     // a -> b  ou  b -> a
        public long concorrentes;
        public long iguais;                      // V(a) = V(b) entre partições (anómalo)
        public long violacoesRelogio;            // a -> b mas L(a) >= L(b)
        public long concorrentesLDistinto;       // a || b com L(a) != L(b)
        public int alarmesSemOrigem;             // verificação adicional (fora da ficha)
        public long entregasNaoCausais = -1;     // ensaio 7(e); -1 = não analisado
        public double mediaRegSemCarimbos;
        public double mediaRegComCarimbos;
        public String relatorio;

        public double proporcaoConcorrentesLDistinto() {
            return concorrentes == 0 ? 0.0 : (double) concorrentesLDistinto / concorrentes;
        }

        public boolean semViolacoes() {
            return violacoesVkSeq == 0 && violacoesRelogio == 0 && linhasInvalidas == 0;
        }
    }

    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            System.out.println("Uso: CausalCheck <N> <pasta> [escritas-replica-<id>.txt]");
            System.exit(1);
        }
        int n = Integer.parseInt(args[0]);
        Path pasta = Paths.get(args[1]);
        Path escritas = args.length > 2 ? Paths.get(args[2]) : null;

        Resultado res = analisar(n, pasta, escritas);
        System.out.print(res.relatorio);
        System.exit(res.semViolacoes() ? 0 : 2);
    }

    public static Resultado analisar(int n, Path pasta, Path escritas) throws IOException {
        Resultado res = new Resultado();
        res.n = n;
        res.registosPorParticao = new int[n];
        StringBuilder out = new StringBuilder();
        List<Ev> evs = new ArrayList<>();

        out.append("=== CausalCheck  N=").append(n).append("  pasta=").append(pasta.toAbsolutePath()).append(" ===\n");

        // ---- 1. leitura dos ficheiros e verificação V[k] == seq
        for (int k = 0; k < n; k++) {
            Path f = pasta.resolve("lider-p" + k + ".txt");
            if (!Files.exists(f)) {
                out.append("p").append(k).append(": ficheiro ausente (").append(f.getFileName()).append(")\n");
                continue;
            }
            int linhas = 0, violacoes = 0;
            for (String line : Files.readAllLines(f, StandardCharsets.UTF_8)) {
                if (line.isBlank()) continue;
                SensorRecord r;
                try {
                    r = SensorRecord.fromLine(line, n);
                } catch (RuntimeException e) {
                    res.linhasInvalidas++;
                    out.append("p").append(k).append(": linha inválida (").append(e.getMessage()).append(")\n");
                    continue;
                }
                linhas++;
                if (r.getVector().get(k) != r.getSeq()) {
                    violacoes++;
                    if (violacoes <= 5) {
                        out.append("p").append(k).append(": V[k]=").append(r.getVector().get(k))
                           .append(" != seq=").append(r.getSeq()).append("  (").append(line.trim()).append(")\n");
                    }
                }
                evs.add(new Ev(k, r));
                res.registosPorParticao[k]++;
                if (r.getSensorId().startsWith("ALARM-")) res.alarmes++;
            }
            res.violacoesVkSeq += violacoes;
            out.append("p").append(k).append(": ").append(linhas).append(" registos; V[").append(k).append("] = seq em ")
               .append(linhas - violacoes).append("/").append(linhas).append(" linhas")
               .append(violacoes == 0 ? "  [OK]" : "  [VIOLAÇÃO x" + violacoes + "]").append("\n");
        }
        res.totalRegistos = evs.size();

        // ---- 2. e 3. classificação dos pares de partições diferentes e condição de relógio
        int mostradas = 0;
        for (int i = 0; i < evs.size(); i++) {
            for (int j = i + 1; j < evs.size(); j++) {
                Ev a = evs.get(i), b = evs.get(j);
                if (a.k == b.k) continue;
                res.paresEntreParticoes++;
                switch (a.r.getVector().compare(b.r.getVector())) {
                    case BEFORE:
                        res.causais++;
                        if (!(a.r.getLamport() < b.r.getLamport())) {
                            res.violacoesRelogio++;
                            if (mostradas++ < 10) violacao(out, a, b);
                        }
                        break;
                    case AFTER:
                        res.causais++;
                        if (!(b.r.getLamport() < a.r.getLamport())) {
                            res.violacoesRelogio++;
                            if (mostradas++ < 10) violacao(out, b, a);
                        }
                        break;
                    case EQUAL:
                        res.iguais++;
                        break;
                    default:
                        res.concorrentes++;
                        if (a.r.getLamport() != b.r.getLamport()) res.concorrentesLDistinto++;
                        break;
                }
            }
        }
        out.append("\nPares de registos de partições diferentes: ").append(res.paresEntreParticoes).append("\n");
        out.append("  causalmente relacionados (a -> b ou b -> a): ").append(res.causais).append("\n");
        out.append("  concorrentes (a || b):                       ").append(res.concorrentes).append("\n");
        if (res.iguais > 0) {
            out.append("  vetores iguais (anómalo):                    ").append(res.iguais).append("\n");
        }
        out.append("Condição de relógio (a -> b  =>  L(a) < L(b)): ")
           .append(res.violacoesRelogio == 0 ? "cumprida em todos os pares  [OK]" : res.violacoesRelogio + " VIOLAÇÕES").append("\n");
        out.append(String.format(Locale.ROOT, "Concorrentes com L distinto (ordenados pelo relógio de Lamport): %d de %d (%.1f%%)%n",
                res.concorrentesLDistinto, res.concorrentes, 100.0 * res.proporcaoConcorrentesLDistinto()));

        // ---- 4. verificação adicional (fora da ficha): cada alarme tem de ter a leitura de origem como antecedente causal
        out.append("\nAlarmes (registos ALARM-*): ").append(res.alarmes).append("\n");
        for (Ev c : evs) {
            if (!c.r.getSensorId().startsWith("ALARM-")) continue;
            if (!temOrigem(evs, c)) {
                res.alarmesSemOrigem++;
                if (res.alarmesSemOrigem <= 5) {
                    out.append("  alarme sem leitura de origem como antecedente causal: ").append(c.id())
                       .append(" ").append(c.r.getSensorId()).append(" V=").append(c.r.getVector()).append("\n");
                }
            }
        }
        out.append("Alarmes sem antecedente causal (verificação adicional): ").append(res.alarmesSemOrigem)
           .append(res.alarmesSemOrigem == 0 ? "  [OK]" : "  [SUSPEITO]").append("\n");

        // ---- 5. vista-lamport.txt: todos os registos por (L, k)
        List<Ev> porLamport = new ArrayList<>(evs);
        porLamport.sort(Comparator.<Ev>comparingLong(e -> e.r.getLamport())
                .thenComparingInt(e -> e.k).thenComparingLong(e -> e.r.getSeq()));
        StringBuilder vista = new StringBuilder();
        for (Ev e : porLamport) {
            vista.append(e.r.getLamport()).append(';').append(e.k).append(';').append(e.r.getSeq()).append(';')
                 .append(e.r.getSensorId()).append(';').append(e.r.getTemperature()).append(';')
                 .append(e.r.getVector()).append('\n');
        }
        Files.createDirectories(pasta);
        Files.writeString(pasta.resolve("vista-lamport.txt"), vista.toString(), StandardCharsets.UTF_8);
        out.append("\nvista-lamport.txt escrita com ").append(porLamport.size()).append(" registos, ordenados por (L, k).\n");

        // ---- 6. custo dos carimbos numa mensagem REG (endereço 127.0.0.1, porto 7000+k)
        long sem = 0, com = 0;
        for (Ev e : evs) {
            int porto = Wire.PORTO_BASE + e.k;
            SensorRecord r = e.r;
            sem += ("REG;127.0.0.1;" + porto + ";" + r.getSeq() + ";" + r.getSensorId() + ";"
                    + r.getTemperature() + ";" + r.getTimestamp()).getBytes(StandardCharsets.UTF_8).length;
            com += Wire.reg("127.0.0.1", porto, r).getBytes(StandardCharsets.UTF_8).length;
        }
        if (!evs.isEmpty()) {
            res.mediaRegSemCarimbos = (double) sem / evs.size();
            res.mediaRegComCarimbos = (double) com / evs.size();
            out.append(String.format(Locale.ROOT, "Tamanho médio de um REG: sem carimbos %.1f bytes | com carimbos %.1f bytes (+%.1f)%n",
                    res.mediaRegSemCarimbos, res.mediaRegComCarimbos, res.mediaRegComCarimbos - res.mediaRegSemCarimbos));
        }

        // ---- 7. ensaio 7(e): alarme escrito na réplica ANTES do registo que o originou
        if (escritas != null && Files.exists(escritas)) {
            res.entregasNaoCausais = entregasNaoCausais(escritas, n, out);
        }

        out.append("\nResumo: V[k]=seq ").append(res.violacoesVkSeq == 0 ? "OK" : "FALHA")
           .append(" | condição de relógio ").append(res.violacoesRelogio == 0 ? "OK" : "FALHA")
           .append(" | linhas inválidas ").append(res.linhasInvalidas).append("\n");

        res.relatorio = out.toString();
        Files.writeString(pasta.resolve("relatorio-causal.txt"), res.relatorio, StandardCharsets.UTF_8);
        return res;
    }

    private static void violacao(StringBuilder out, Ev antes, Ev depois) {
        out.append("VIOLAÇÃO da condição de relógio: ").append(antes.id()).append(" -> ").append(depois.id())
           .append(" mas L=").append(antes.r.getLamport()).append(" e L=").append(depois.r.getLamport()).append("\n");
    }

    // existe uma leitura do sensor X, com a mesma temperatura, que precede causalmente o alarme ALARM-X?
    private static boolean temOrigem(List<Ev> evs, Ev alarme) {
        String sensor = alarme.r.getSensorId().substring("ALARM-".length());
        for (Ev a : evs) {
            if (a.r.getSensorId().equals(sensor) && a.r.getTemperature() == alarme.r.getTemperature()
                    && a.r.getVector().compare(alarme.r.getVector()) == VectorClock.Order.BEFORE) {
                return true;
            }
        }
        return false;
    }

    // Lê escritas-replica-<id>.txt (epochMillis;p<k>;<seq>;<linha>) e conta os alarmes gravados antes de uma
    // leitura de origem que os precede causalmente e que a mesma réplica também guarda.
    private static long entregasNaoCausais(Path escritas, int n, StringBuilder out) throws IOException {
        List<long[]> tempos = new ArrayList<>();
        List<SensorRecord> regs = new ArrayList<>();
        for (String line : Files.readAllLines(escritas, StandardCharsets.UTF_8)) {
            if (line.isBlank()) continue;
            String[] f = line.split(";", 4);
            if (f.length != 4) continue;
            try {
                long t = Long.parseLong(f[0]);
                SensorRecord r = SensorRecord.fromLine(f[3], n);
                tempos.add(new long[] { t });
                regs.add(r);
            } catch (RuntimeException e) {
                // linha que não se consegue interpretar: ignorada
            }
        }
        long total = 0;
        for (int c = 0; c < regs.size(); c++) {
            SensorRecord alarme = regs.get(c);
            if (!alarme.getSensorId().startsWith("ALARM-")) continue;
            String sensor = alarme.getSensorId().substring("ALARM-".length());
            for (int a = 0; a < regs.size(); a++) {
                SensorRecord orig = regs.get(a);
                if (orig.getSensorId().equals(sensor) && orig.getTemperature() == alarme.getTemperature()
                        && orig.getVector().compare(alarme.getVector()) == VectorClock.Order.BEFORE
                        && tempos.get(c)[0] < tempos.get(a)[0]) {
                    total++;
                    if (total <= 10) {
                        out.append("ENTREGA NÃO CAUSAL na réplica: alarme seq=").append(alarme.getSeq()).append(" (")
                           .append(alarme.getSensorId()).append(") escrito ").append(tempos.get(a)[0] - tempos.get(c)[0])
                           .append(" ms antes da leitura de origem seq=").append(orig.getSeq()).append("\n");
                    }
                }
            }
        }
        out.append("Alarmes escritos antes da leitura que os originou (réplica ").append(escritas.getFileName())
           .append("): ").append(total).append("\n");
        return total;
    }
}

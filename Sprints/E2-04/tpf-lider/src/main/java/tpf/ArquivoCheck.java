package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Stream;

/**
 * Ferramenta de análise offline:
 * {@code ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]}
 *
 * Lê apenas ficheiros do disco e produz um relatório com as 6 secções exigidas:
 * 1. Durabilidade
 * 2. Replicação final
 * 3. Ocupação
 * 4. Reparações
 * 5. Zero-knowledge
 * 6. Integridade
 */
public final class ArquivoCheck {

    public record Relatorio(String texto,
                            int duraveisPerdidos,
                            int nuncaSeladosPerdidos,
                            int seladosSemDuravelPerdidos,
                            int chunksMenosR,
                            int chunksIgualR,
                            int chunksMaisR,
                            double desvioPadraoOcupacao,
                            int violacoesQuota,
                            int ocorrenciasTextoClaro,
                            int eventosIntegridade,
                            int eventosPosseFalhou) {}

    private record Evento(long ts, String tipo, String resto, String[] campos) {}

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
            System.exit(1);
        }

        Path pastaLider = Paths.get(args[0]);
        List<Path> pastasReplicas = new ArrayList<>();
        Path falhasFile = null;

        for (int i = 1; i < args.length; i++) {
            Path p = Paths.get(args[i]);
            if (i == args.length - 1 && Files.isRegularFile(p)) {
                falhasFile = p;
            } else {
                pastasReplicas.add(p);
            }
        }

        String refProp = System.getProperty("tpf.ref");
        Path refLog = (refProp != null && !refProp.isBlank()) ? Paths.get(refProp) : null;
        String refEvProp = System.getProperty("tpf.refEventos");
        Path refEv = (refEvProp != null && !refEvProp.isBlank()) ? Paths.get(refEvProp) : null;

        Relatorio rel = analisar(pastaLider, pastasReplicas, falhasFile, refLog, refEv, Wire.getR());
        System.out.println(rel.texto());
    }

    public static Relatorio analisar(Path pastaLider,
                                     List<Path> pastasReplicas,
                                     Path falhasFile,
                                     Path refLogOpcional,
                                     Path refEventosOpcional,
                                     int rAlvo) throws IOException {
        Path logFinal = pastaLider.resolve("registos.log");
        Path catalogoFile = pastaLider.resolve("catalogo.txt");
        Path eventosFile = pastaLider.resolve("eventos-lider.txt");

        // Deteta ficheiros de referência colocados dentro de pastaLider caso não tenham sido passados explicitamente
        Path refLog = refLogOpcional;
        if (refLog == null && Files.exists(pastaLider.resolve("registos-ref.log"))) {
            refLog = pastaLider.resolve("registos-ref.log");
        }
        Path refEventos = refEventosOpcional;
        if (refEventos == null && Files.exists(pastaLider.resolve("eventos-lider-ref.txt"))) {
            refEventos = pastaLider.resolve("eventos-lider-ref.txt");
        }

        List<Registo> registosFinais = lerRegistos(logFinal);
        List<Registo> registosRef = (refLog != null && Files.exists(refLog)) ? lerRegistos(refLog) : registosFinais;
        List<EntradaCatalogo> catalogo = lerCatalogo(catalogoFile);
        List<Evento> eventos = lerEventos(eventosFile);
        List<Evento> eventosRef = (refEventos != null && Files.exists(refEventos)) ? lerEventos(refEventos) : eventos;

        StringBuilder sb = new StringBuilder();
        sb.append("====================================================================\n");
        sb.append("                    RELATÓRIO ARQUIVOCHECK (E2-04)                  \n");
        sb.append("====================================================================\n");
        sb.append("Pasta líder : ").append(pastaLider.toAbsolutePath()).append("\n");
        sb.append("R alvo      : ").append(rAlvo).append("\n\n");

        // ==================== 1. DURABILIDADE ====================
        sb.append("## 1. Durabilidade\n");
        Set<Long> lsnsFinais = new TreeSet<>();
        for (Registo r : registosFinais) lsnsFinais.add(r.getLsn());

        // Mapeia intervalos selados e chunks duráveis a partir dos eventos de referência
        Map<String, long[]> intervaloPorChunk = new LinkedHashMap<>();
        Set<String> chunksDuraveis = new HashSet<>();
        for (Evento ev : eventosRef) {
            if ("SELADO".equals(ev.tipo())) {
                String cid = extrairParam(ev.resto(), "chunkId");
                String de = extrairParam(ev.resto(), "de");
                String ate = extrairParam(ev.resto(), "ate");
                if (cid != null && de != null && ate != null) {
                    intervaloPorChunk.put(cid, new long[]{Long.parseLong(de), Long.parseLong(ate)});
                }
            } else if ("DURAVEL".equals(ev.tipo()) && ev.campos().length >= 3) {
                chunksDuraveis.add(ev.campos()[2].trim());
            }
        }
        for (EntradaCatalogo e : catalogo) {
            intervaloPorChunk.putIfAbsent(e.getChunkId(), new long[]{e.getLsnDe(), e.getLsnAte()});
            if (e.getEstado() == EntradaCatalogo.Estado.DURAVEL) {
                chunksDuraveis.add(e.getChunkId());
            }
        }

        List<Long> nuncaSelados = new ArrayList<>();
        List<Long> seladosSemDuravel = new ArrayList<>();
        List<Long> duraveisPerdidosLista = new ArrayList<>();

        for (Registo r : registosRef) {
            long lsn = r.getLsn();
            if (lsnsFinais.contains(lsn)) continue;

            String chunkDoLsn = null;
            for (Map.Entry<String, long[]> en : intervaloPorChunk.entrySet()) {
                if (lsn >= en.getValue()[0] && lsn <= en.getValue()[1]) {
                    chunkDoLsn = en.getKey();
                    break;
                }
            }
            if (chunkDoLsn == null) {
                nuncaSelados.add(lsn);
            } else if (!chunksDuraveis.contains(chunkDoLsn)) {
                seladosSemDuravel.add(lsn);
            } else {
                duraveisPerdidosLista.add(lsn);
            }
        }

        sb.append(String.format("  Registos de referência   : %d%n", registosRef.size()));
        sb.append(String.format("  Registos no log final    : %d%n", registosFinais.size()));
        sb.append(String.format("  Nunca selados (perdidos) : %d %s%n", nuncaSelados.size(), resumirLsns(nuncaSelados)));
        sb.append(String.format("  Selados sem DURAVEL      : %d %s%n", seladosSemDuravel.size(), resumirLsns(seladosSemDuravel)));
        sb.append(String.format("  Duráveis perdidos        : %d %s%n%n", duraveisPerdidosLista.size(), resumirLsns(duraveisPerdidosLista)));

        // ==================== 2. REPLICAÇÃO FINAL ====================
        sb.append("## 2. Replicação final\n");
        Map<String, Path> pastaPorReplica = new LinkedHashMap<>();
        Map<String, Set<String>> chunksReaisPorReplica = new LinkedHashMap<>();
        Map<String, Set<String>> replicasReaisPorChunk = new LinkedHashMap<>();

        for (Path pastaRep : pastasReplicas) {
            String repId = extrairIdReplica(pastaRep);
            pastaPorReplica.put(repId, pastaRep);
            Set<String> cids = listarChunksPasta(pastaRep);
            chunksReaisPorReplica.put(repId, cids);
            for (String cid : cids) {
                replicasReaisPorChunk.computeIfAbsent(cid, k -> new LinkedHashSet<>()).add(repId);
            }
        }

        int menosR = 0, igualR = 0, maisR = 0;
        int divergencias = 0;
        Set<String> conhecidos = new HashSet<>();

        for (EntradaCatalogo e : catalogo) {
            String cid = e.getChunkId();
            conhecidos.add(cid);
            Set<String> reais = replicasReaisPorChunk.getOrDefault(cid, Collections.emptySet());
            Set<String> noCat = e.getReplicas();

            int nReais = reais.size();
            if (nReais < rAlvo) menosR++;
            else if (nReais == rAlvo) igualR++;
            else maisR++;

            boolean difere = !reais.equals(noCat);
            if (difere) divergencias++;
            sb.append(String.format("  %s [LSN %d..%d]: reais=%s (%d) | catalogo=%s (%d)%s%n",
                    cid.substring(0, Math.min(12, cid.length())),
                    e.getLsnDe(), e.getLsnAte(),
                    reais, nReais, noCat, noCat.size(),
                    difere ? " [DIVERGENCIA]" : ""));
        }

        int orfaos = 0;
        for (Map.Entry<String, Set<String>> e : replicasReaisPorChunk.entrySet()) {
            if (!conhecidos.contains(e.getKey())) {
                orfaos++;
                sb.append("  [ORFAO] ").append(e.getKey()).append(" em ").append(e.getValue()).append("\n");
            }
        }

        sb.append(String.format("  Resumo: < R = %d | == R = %d | > R = %d | divergencias = %d | orfaos = %d%n%n",
                menosR, igualR, maisR, divergencias, orfaos));

        // ==================== 3. OCUPAÇÃO ====================
        sb.append("## 3. Ocupação\n");
        List<Double> percentagens = new ArrayList<>();
        int violacoesQuota = 0;

        for (Map.Entry<String, Path> entry : pastaPorReplica.entrySet()) {
            String repId = entry.getKey();
            Path pastaRep = entry.getValue();
            long usados = calcularBytesBin(pastaRep);
            long quota = lerQuotaReplica(pastaRep);
            double pct = (quota > 0) ? (100.0 * usados / quota) : 0.0;
            percentagens.add(pct);

            boolean excedeu = (quota > 0 && usados > quota);
            if (excedeu) violacoesQuota++;

            sb.append(String.format(Locale.ROOT,
                    "  %-8s: usados=%10d B | quota=%10d B | ocupacao=%6.2f%%%s%n",
                    repId, usados, quota, pct, excedeu ? " [EXCEDEU QUOTA]" : ""));
        }

        double desvio = calcularDesvioPadrao(percentagens);
        sb.append(String.format(Locale.ROOT, "  Desvio-padrão das percentagens: %.2f pontos percentuais | Violações de quota: %d%n%n",
                desvio, violacoesQuota));

        // ==================== 4. REPARAÇÕES ====================
        sb.append("## 4. Reparações\n");
        // Combina eventos atuais com eventos de referência (se distintos) ordenados por timestamp
        List<Evento> todosEventos = new ArrayList<>();
        if (refEventos != null && !refEventos.equals(eventosFile)) {
            todosEventos.addAll(eventosRef);
        }
        todosEventos.addAll(eventos);
        todosEventos.sort(Comparator.comparingLong(Evento::ts));

        if (falhasFile != null && Files.exists(falhasFile)) {
            List<String[]> falhas = new ArrayList<>();
            for (String lf : Files.readAllLines(falhasFile, StandardCharsets.UTF_8)) {
                String l = lf.trim();
                if (l.isEmpty() || l.startsWith("#")) continue;
                String[] pf = l.split(";", -1);
                if (pf.length >= 2) falhas.add(new String[]{pf[0].trim(), pf[1].trim()});
            }

            for (int fi = 0; fi < falhas.size(); fi++) {
                String rep = falhas.get(fi)[0];
                long tsFalha = Long.parseLong(falhas.get(fi)[1]);
                long tsLimite = (fi + 1 < falhas.size())
                        ? Long.parseLong(falhas.get(fi + 1)[1])
                        : Long.MAX_VALUE;

                long tsMorta = -1L;
                long tsPrimeiraRep = -1L;
                long tsUltimoAck = -1L;
                Set<String> chunksReparados = new LinkedHashSet<>();
                Set<String> paresRepDestino = new HashSet<>();

                for (Evento ev : todosEventos) {
                    if (ev.ts() < tsFalha || ev.ts() >= tsLimite) continue;
                    if (tsMorta < 0 && "MORTA".equals(ev.tipo()) && ev.campos().length >= 3 && ev.campos()[2].trim().equals(rep)) {
                        tsMorta = ev.ts();
                    }
                    if (tsMorta > 0 && ev.ts() >= tsMorta) {
                        if ("REGRESSO".equals(ev.tipo()) && ev.campos().length >= 3 && ev.campos()[2].trim().equals(rep)) {
                            break; // Terminou a janela desta falha
                        }
                        if ("REPARACAO".equals(ev.tipo()) && ev.campos().length >= 5) {
                            String cid = ev.campos()[2].trim();
                            String dest = ev.campos()[4].trim();
                            if (tsPrimeiraRep < 0) tsPrimeiraRep = ev.ts();
                            chunksReparados.add(cid);
                            paresRepDestino.add(cid + "|" + dest);
                        } else if ("ACK".equals(ev.tipo()) && ev.campos().length >= 4) {
                            String cid = ev.campos()[2].trim();
                            String dest = ev.campos()[3].trim();
                            if (paresRepDestino.contains(cid + "|" + dest)) {
                                tsUltimoAck = ev.ts();
                            }
                        }
                    }
                }

                String det = (tsMorta > 0) ? String.format(Locale.ROOT, "%.2f s", (tsMorta - tsFalha) / 1000.0) : "N/A";
                String iniRep = (tsPrimeiraRep > 0) ? String.format(Locale.ROOT, "%.2f s", (tsPrimeiraRep - tsFalha) / 1000.0) : "N/A";
                String durRep = (tsMorta > 0 && tsUltimoAck > 0)
                        ? String.format(Locale.ROOT, "%.2f s", (tsUltimoAck - tsMorta) / 1000.0)
                        : "N/A";

                sb.append(String.format(Locale.ROOT,
                        "  Falha %-6s @ %d | MORTA=%d (+%s) | 1.ª REPARACAO=%d (+%s) | último ACK=%d (duração=%s) | chunks=%d%n",
                        rep, tsFalha, tsMorta, det, tsPrimeiraRep, iniRep, tsUltimoAck, durRep, chunksReparados.size()));
            }
            sb.append("\n");
        } else {
            sb.append("  (Sem ficheiro falhas.txt indicado)\n\n");
        }

        // ==================== 5. ZERO-KNOWLEDGE ====================
        sb.append("## 5. Zero-knowledge\n");
        Set<String> textosAlvo = new LinkedHashSet<>();
        for (Registo r : registosFinais) {
            if (r.getTexto() != null && r.getTexto().length() > 8) textosAlvo.add(r.getTexto());
        }
        for (Registo r : registosRef) {
            if (r.getTexto() != null && r.getTexto().length() > 8) textosAlvo.add(r.getTexto());
        }

        int ocorrenciasClaro = 0;
        Map<String, String> textosB64 = new LinkedHashMap<>();
        for (String texto : textosAlvo) {
            textosB64.put(texto, Base64.getEncoder().encodeToString(texto.getBytes(StandardCharsets.UTF_8)));
        }
        for (Map.Entry<String, Path> entry : pastaPorReplica.entrySet()) {
            Path pastaRep = entry.getValue();
            if (!Files.exists(pastaRep)) continue;
            try (Stream<Path> walk = Files.walk(pastaRep)) {
                for (Path f : walk.filter(Files::isRegularFile).toList()) {
                    byte[] bytes = Files.readAllBytes(f);
                    String rawIso = new String(bytes, StandardCharsets.ISO_8859_1);
                    String rawUtf8 = new String(bytes, StandardCharsets.UTF_8);
                    for (Map.Entry<String, String> t : textosB64.entrySet()) {
                        String texto = t.getKey();
                        String b64 = t.getValue();
                        if (rawUtf8.contains(texto) || rawIso.contains(texto) || rawUtf8.contains(b64)) {
                            ocorrenciasClaro++;
                            sb.append("  [VIOLACAO] texto encontrado em ").append(f).append("\n");
                            break;
                        }
                    }
                }
            }
        }
        sb.append(String.format("  Textos verificados (> 8 chars): %d | Ocorrências em claro nas réplicas: %d%n%n",
                textosAlvo.size(), ocorrenciasClaro));

        // ==================== 6. INTEGRIDADE ====================
        sb.append("## 6. Integridade\n");
        Map<String, Integer> intPorRep = new LinkedHashMap<>();
        Map<String, Integer> possePorRep = new LinkedHashMap<>();
        int totalInt = 0, totalPosse = 0;

        for (Evento ev : todosEventos) {
            if ("INTEGRIDADE".equals(ev.tipo())) {
                totalInt++;
                String rep = (ev.campos().length >= 4) ? ev.campos()[3].trim() : "desconhecida";
                intPorRep.merge(rep, 1, Integer::sum);
            } else if ("POSSE_FALHOU".equals(ev.tipo())) {
                totalPosse++;
                String rep = (ev.campos().length >= 4) ? ev.campos()[3].trim() : "desconhecida";
                possePorRep.merge(rep, 1, Integer::sum);
            }
        }

        sb.append("  INTEGRIDADE  total=").append(totalInt).append(" por réplica=").append(intPorRep).append("\n");
        sb.append("  POSSE_FALHOU total=").append(totalPosse).append(" por réplica=").append(possePorRep).append("\n");
        sb.append("====================================================================\n");

        return new Relatorio(
                sb.toString(),
                duraveisPerdidosLista.size(),
                nuncaSelados.size(),
                seladosSemDuravel.size(),
                menosR,
                igualR,
                maisR,
                desvio,
                violacoesQuota,
                ocorrenciasClaro,
                totalInt,
                totalPosse
        );
    }

    // =================  HELPERS DE LEITURA  =================

    private static List<Registo> lerRegistos(Path f) throws IOException {
        List<Registo> lista = new ArrayList<>();
        if (f == null || !Files.exists(f)) return lista;
        for (String l : Files.readAllLines(f, StandardCharsets.UTF_8)) {
            if (!l.isBlank()) {
                try {
                    lista.add(Registo.fromLogLine(l));
                } catch (Exception ignored) {}
            }
        }
        return lista;
    }

    private static List<EntradaCatalogo> lerCatalogo(Path f) throws IOException {
        List<EntradaCatalogo> lista = new ArrayList<>();
        if (f == null || !Files.exists(f)) return lista;
        for (String l : Files.readAllLines(f, StandardCharsets.UTF_8)) {
            if (!l.isBlank()) {
                try {
                    lista.add(EntradaCatalogo.fromCatalogLine(l));
                } catch (Exception ignored) {}
            }
        }
        return lista;
    }

    private static List<Evento> lerEventos(Path f) throws IOException {
        List<Evento> lista = new ArrayList<>();
        if (f == null || !Files.exists(f)) return lista;
        for (String l : Files.readAllLines(f, StandardCharsets.UTF_8)) {
            String t = l.trim();
            if (t.isEmpty()) continue;
            String[] p = t.split(";", -1);
            if (p.length >= 2) {
                try {
                    long ts = Long.parseLong(p[0].trim());
                    String tipo = p[1].trim();
                    String resto = (p.length >= 3) ? t.substring(t.indexOf(';', t.indexOf(';') + 1) + 1) : "";
                    lista.add(new Evento(ts, tipo, resto, p));
                } catch (Exception ignored) {}
            }
        }
        return lista;
    }

    private static String extrairParam(String resto, String chave) {
        String prefixo = chave + "=";
        for (String parte : resto.split(";")) {
            if (parte.startsWith(prefixo)) {
                return parte.substring(prefixo.length()).trim();
            }
        }
        return null;
    }

    private static String extrairIdReplica(Path pasta) {
        String nome = pasta.toAbsolutePath().getFileName().toString();
        if (nome.startsWith("dados-")) {
            return nome.substring("dados-".length());
        }
        return nome;
    }

    private static Set<String> listarChunksPasta(Path pasta) throws IOException {
        Set<String> cids = new LinkedHashSet<>();
        if (!Files.exists(pasta)) return cids;
        try (Stream<Path> s = Files.list(pasta)) {
            for (Path p : s.toList()) {
                String nome = p.getFileName().toString();
                if (Files.isRegularFile(p) && nome.endsWith(".bin") && !nome.equals("manifesto.bin")) {
                    cids.add(nome.substring(0, nome.length() - 4));
                }
            }
        }
        return cids;
    }

    private static long calcularBytesBin(Path pasta) throws IOException {
        long soma = 0L;
        if (!Files.exists(pasta)) return 0L;
        try (Stream<Path> s = Files.list(pasta)) {
            for (Path p : s.toList()) {
                String nome = p.getFileName().toString();
                if (Files.isRegularFile(p) && nome.endsWith(".bin") && !nome.equals("manifesto.bin")) {
                    soma += Files.size(p);
                }
            }
        }
        return soma;
    }

    private static long lerQuotaReplica(Path pasta) {
        Path qf = pasta.resolve("quota.txt");
        if (Files.exists(qf)) {
            try {
                return Long.parseLong(Files.readString(qf, StandardCharsets.UTF_8).trim());
            } catch (Exception ignored) {}
        }
        return 0L;
    }

    private static double calcularDesvioPadrao(List<Double> valores) {
        if (valores.isEmpty()) return 0.0;
        double media = 0.0;
        for (double v : valores) media += v;
        media /= valores.size();
        double soma = 0.0;
        for (double v : valores) soma += (v - media) * (v - media);
        return Math.sqrt(soma / valores.size());
    }

    private static String resumirLsns(List<Long> lsns) {
        if (lsns.isEmpty()) return "[]";
        if (lsns.size() <= 10) return lsns.toString();
        return "[" + lsns.get(0) + ".." + lsns.get(lsns.size() - 1) + " (" + lsns.size() + ")]";
    }
}

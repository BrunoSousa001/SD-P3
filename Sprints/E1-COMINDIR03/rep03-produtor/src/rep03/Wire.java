package rep03;

public final class Wire {
    public static final int LIMITE_RETIDOS = 10;   // acima deste número de retidos, a réplica recupera por TCP
    public static final int T_TCP_MS = 5000;       // tempo máximo (timeout) de 5s para ligação e leitura TCP
    public static final int PORTO_BASE = 7000;     // porto de recuperação do líder da partição k: 7000 + k
    public static final double LIMIAR_ALARME = 28.0; // temperatura a partir da qual o processador publica um alarme

    private Wire() { } // Construtor privado para impedir instanciar esta classe utilitária

    // Tópicos IPFS:
    public static String topicIn(int k)   { return "rep03-in-p" + k; } // Tópico de entrada: produtor/processador -> líder
    public static String topicData(int k) { return "rep03-p" + k; }    // Tópico de dados: líder -> réplicas e processador

    // Mensagem de entrada: "IN;S01;22.5;<L>;<V>"
    // O produtor envia sempre L = 0 e V = (0,...,0); o processador envia o seu Lp e Vp.
    public static String in(String sensor, double temp, long lamport, VectorClock vector) {
        return "IN;" + sensor + ";" + temp + ";" + lamport + ";" + vector;
    }

    // Mensagem de propagação: "REG;<endereço>;<porto>;<seq>;<sensor>;<temperatura>;<instante>;<L>;<V>"
    // O líder cola o seu IP e Porto TCP para a réplica saber a quem ligar na recuperação.
    public static String reg(String host, int port, SensorRecord r) {
        return "REG;" + host + ";" + port + ";" + r.toLine();
    }

    // Extrai o tipo da mensagem ("IN" ou "REG")
    public static String type(String msg) {
        String m = msg.trim();
        int i = m.indexOf(';');
        if (i <= 0) {
            throw new IllegalArgumentException("Mensagem sem tipo: " + msg);
        }
        return m.substring(0, i);
    }

    // Conteúdo da mensagem sem o tipo
    public static String body(String msg) {
        String m = msg.trim();
        return m.substring(m.indexOf(';') + 1);
    }

    // Divide uma mensagem REG em { endereço, porto, linha_do_registo }
    public static String[] regParts(String msg) {
        String[] f = msg.trim().split(";", 4);
        if (f.length != 4 || !f[0].equals("REG")) {
            throw new IllegalArgumentException("REG mal formado: " + msg);
        }
        return new String[] { f[1], f[2], f[3] };
    }
}

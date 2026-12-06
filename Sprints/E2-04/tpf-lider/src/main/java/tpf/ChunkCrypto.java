package tpf;

import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;

/**
 * Cifra autenticada HKDF-SHA256 + AES-256-GCM usada tanto para chunks como para manifestos.
 *
 * Garantias:
 * - Cada objeto usa salt (32 B) e nonce (12 B) únicos e aleatórios (exceto com Falha 6 ativa).
 * - AAD inclui "tpf-v1" || versaoChave || salt || nonce.
 * - chunkId = SHA-256(ciphertext) (exceto com Falha 2 ativa).
 * - Na abertura (open), o SHA-256 do texto cifrado é verificado SEMPRE antes de invocar AES-GCM.
 */
public final class ChunkCrypto {

    public static final int KEY_VERSION = 1;
    public static final int SALT_BYTES  = 32;
    public static final int NONCE_BYTES = 12;
    public static final int TAG_BITS    = 128; // 16 bytes

    private static final SecureRandom RNG = new SecureRandom();

    private ChunkCrypto() {}

    /**
     * Representa o resultado da selagem criptográfica de um chunk ou manifesto.
     */
    public record Sealed(String chunkId,
                         int keyVersion,
                         byte[] salt,
                         byte[] nonce,
                         byte[] ciphertext,
                         String hdrLine) {
        public String saltB64() {
            return Base64.getEncoder().encodeToString(salt);
        }

        public String nonceB64() {
            return Base64.getEncoder().encodeToString(nonce);
        }

        public String dadosB64() {
            return Base64.getEncoder().encodeToString(ciphertext);
        }
    }

    /**
     * Cifra dados (chunk ou manifesto) com HKDF-SHA256 + AES-256-GCM.
     */
    public static Sealed cifrar(byte[] plaintextComPadding, byte[] masterKey) throws Exception {
        byte[] salt = new byte[SALT_BYTES];
        byte[] nonce = new byte[NONCE_BYTES];
        RNG.nextBytes(salt);

        if (Wire.isFalhaNonceZero()) {
            // Falha 6 injetada: nonce fixo a zero (12 bytes) em todos os chunks
            Arrays.fill(nonce, (byte) 0);
        } else {
            RNG.nextBytes(nonce);
        }

        // 1. Deriva a DEK (32 bytes) com HKDF-SHA256(MK, salt, "tpf-chunk-v1")
        byte[] dek = hkdfSha256(masterKey, salt, "tpf-chunk-v1".getBytes(StandardCharsets.UTF_8), 32);

        // 2. Constrói o AAD: "tpf-v1" || versaoChave (4 B) || salt (32 B) || nonce (12 B)
        byte[] aad = construirAad(KEY_VERSION, salt, nonce);

        // 3. Cifra com AES-256-GCM
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        SecretKeySpec keySpec = new SecretKeySpec(dek, "AES");
        GCMParameterSpec gcmSpec = new GCMParameterSpec(TAG_BITS, nonce);
        cipher.init(Cipher.ENCRYPT_MODE, keySpec, gcmSpec);
        cipher.updateAAD(aad);
        byte[] ciphertext = cipher.doFinal(plaintextComPadding);

        // 4. Calcula chunkId (normal: SHA-256 do texto cifrado; Falha 2: SHA-256 do texto em claro)
        String chunkId = Wire.isFalhaIdClaro()
                ? sha256Hex(plaintextComPadding)
                : sha256Hex(ciphertext);

        String saltB64 = Base64.getEncoder().encodeToString(salt);
        String nonceB64 = Base64.getEncoder().encodeToString(nonce);
        String hdrLine = KEY_VERSION + ";" + saltB64 + ";" + nonceB64;

        return new Sealed(chunkId, KEY_VERSION, salt, nonce, ciphertext, hdrLine);
    }

    /**
     * Abre (decifra) a partir do cabeçalho em linha (.hdr).
     */
    public static byte[] open(String chunkId, byte[] ciphertext, String hdrLine, byte[] masterKey) throws Exception {
        String[] partes = hdrLine.trim().split(";");
        if (partes.length < 3) {
            throw new IllegalArgumentException("Cabeçalho (.hdr) inválido: " + hdrLine);
        }
        int keyVersion = Integer.parseInt(partes[0].trim());
        byte[] salt = Base64.getDecoder().decode(partes[1].trim());
        byte[] nonce = Base64.getDecoder().decode(partes[2].trim());
        return open(chunkId, keyVersion, salt, nonce, ciphertext, masterKey);
    }

    /**
     * Abre (decifra) um chunk ou manifesto.
     * Ordem obrigatória:
     * 1. Verifica SHA-256(ciphertext) == chunkId ANTES de decifrar;
     * 2. Valida keyVersion;
     * 3. Deriva DEK com HKDF-SHA256 e reconstrói AAD;
     * 4. Decifra e valida tag AES-256-GCM.
     */
    public static byte[] open(String chunkId,
                              int keyVersion,
                              byte[] salt,
                              byte[] nonce,
                              byte[] ciphertext,
                              byte[] masterKey) throws Exception {
        // 1. Verificação obrigatória do hash do texto cifrado ANTES de decifrar
        if (!verificarHash(chunkId, ciphertext)) {
            throw new SecurityException("INTEGRIDADE: SHA-256 do texto cifrado não coincide com " + chunkId);
        }

        // 2. Validação da versão da chave
        if (keyVersion != KEY_VERSION) {
            throw new SecurityException("Versão da chave desconhecida: " + keyVersion);
        }

        // 3. Derivação da DEK e reconstrução dos AAD
        byte[] dek = hkdfSha256(masterKey, salt, "tpf-chunk-v1".getBytes(StandardCharsets.UTF_8), 32);
        byte[] aad = construirAad(keyVersion, salt, nonce);

        // 4. Decifra e autentica com AES-256-GCM (lança AEADBadTagException se adulterado)
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        SecretKeySpec keySpec = new SecretKeySpec(dek, "AES");
        GCMParameterSpec gcmSpec = new GCMParameterSpec(TAG_BITS, nonce);
        cipher.init(Cipher.DECRYPT_MODE, keySpec, gcmSpec);
        cipher.updateAAD(aad);
        return cipher.doFinal(ciphertext);
    }

    /** Verifica se SHA-256(ciphertext) coincide com chunkId (case-insensitive). */
    public static boolean verificarHash(String chunkId, byte[] ciphertext) {
        if (chunkId == null || ciphertext == null) return false;
        return sha256Hex(ciphertext).equalsIgnoreCase(chunkId.trim());
    }

    public static byte[] construirAad(int keyVersion, byte[] salt, byte[] nonce) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        baos.write("tpf-v1".getBytes(StandardCharsets.UTF_8));
        baos.write(ByteBuffer.allocate(4).putInt(keyVersion).array());
        baos.write(salt);
        baos.write(nonce);
        return baos.toByteArray();
    }

    /** HKDF-SHA256 (RFC 5869) para 1 bloco de saída (até 32 bytes). */
    public static byte[] hkdfSha256(byte[] ikm, byte[] salt, byte[] info, int length) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(salt, "HmacSHA256"));
        byte[] prk = mac.doFinal(ikm);

        mac.init(new SecretKeySpec(prk, "HmacSHA256"));
        mac.update(info);
        mac.update((byte) 0x01);
        byte[] okm = mac.doFinal();
        return Arrays.copyOf(okm, length);
    }

    public static String sha256Hex(byte[] dados) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest(dados);
            StringBuilder sb = new StringBuilder(64);
            for (byte b : hash) {
                sb.append(String.format("%02x", b));
            }
            return sb.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException(e);
        }
    }

    public static String sha256Hex(byte[] parte1, byte[] parte2) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update(parte1);
            md.update(parte2);
            byte[] hash = md.digest();
            StringBuilder sb = new StringBuilder(64);
            for (byte b : hash) {
                sb.append(String.format("%02x", b));
            }
            return sb.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException(e);
        }
    }
}

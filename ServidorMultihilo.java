import java.io.*;
import java.net.*;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.*;

/**
 * SERVIDOR MULTIHILO - MathBot Server v4.0
 *
 * Servidor de sockets con soporte multihilo que atiende múltiples clientes simultáneos.
 * Cada cliente se gestiona en un hilo independiente (Thread).
 *
 * Comandos soportados:
 *   HELLO "nombre"                  -> Registra el nombre de usuario
 *   DATETIME                        -> Devuelve fecha y hora actual
 *   RESOLVE "expresion"             -> Evalúa la expresión matemática
 *   LIST                            -> Lista los clientes conectados actualmente
 *   MSG *NombreCliente "texto"      -> Envía mensaje privado a un cliente específico
 *   MSG *ALL "texto"                -> Envía mensaje a todos los clientes conectados
 *   HISTORY                         -> Devuelve el historial de operaciones matemáticas
 *   STATUS                          -> Devuelve información del servidor
 *   STOCK ADD "item" cantidad       -> Agrega stock al inventario propio
 *   STOCK REMOVE "item" cantidad    -> Quita stock del inventario propio
 *   STOCK LIST                      -> Muestra el inventario propio
 *   TRANSFER *Destino "item" cant   -> Transfiere stock a otro cliente
 *   EXIT                            -> Cierra la conexión con el cliente
 */
public class ServidorMultihilo {

    private static final int PUERTO = 4000;

    // Mapa de clientes conectados: nombreUsuario -> manejador del cliente
    private static final ConcurrentHashMap<String, ManejadorCliente> clientesConectados
            = new ConcurrentHashMap<>();

    // Historial global de operaciones matemáticas
    private static final List<String> historial
            = Collections.synchronizedList(new ArrayList<>());

    // Historial global de transferencias de stock
    private static final List<String> historialStock
            = Collections.synchronizedList(new ArrayList<>());

    // Log general del servidor
    private static final List<String> logServidor
            = Collections.synchronizedList(new ArrayList<>());

    private static int totalConexiones = 0;
    private static long tiempoInicio = System.currentTimeMillis();

    static final SimpleDateFormat SDF_HORA    = new SimpleDateFormat("HH:mm:ss");
    static final SimpleDateFormat SDF_FECHORA = new SimpleDateFormat("dd/MM/yyyy HH:mm:ss");

    // ─────────────────────────────────────────────────────────────────────────
    //  MAIN
    // ─────────────────────────────────────────────────────────────────────────

    public static void main(String[] args) {
        System.out.println("╔══════════════════════════════════════════════╗");
        System.out.println("║     MATHBOT SERVER v4.0 - MULTIHILO          ║");
        System.out.println("║  Cálculo + Mensajería + Stock + Transferencias║");
        System.out.println("╚══════════════════════════════════════════════╝");
        System.out.println("[SERVER] Iniciando en puerto " + PUERTO + "...");

        try (ServerSocket serverSocket = new ServerSocket(PUERTO)) {
            System.out.println("[SERVER] Listo. Esperando conexiones...\n");

            while (true) {
                Socket socketCliente = serverSocket.accept();
                totalConexiones++;

                String ip = socketCliente.getInetAddress().getHostAddress();
                log("[CONEXIÓN #" + totalConexiones + "] Nueva conexión desde: " + ip);

                ManejadorCliente manejador = new ManejadorCliente(socketCliente, totalConexiones);
                Thread hilo = new Thread(manejador);
                hilo.setDaemon(true);
                hilo.start();
            }

        } catch (IOException e) {
            System.err.println("[ERROR] No se pudo iniciar el servidor: " + e.getMessage());
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  MÉTODOS ESTÁTICOS COMPARTIDOS
    // ─────────────────────────────────────────────────────────────────────────

    static synchronized void log(String mensaje) {
        String entrada = "[" + SDF_HORA.format(new Date()) + "] " + mensaje;
        System.out.println(entrada);
        logServidor.add(entrada);
    }

    static synchronized String registrarCliente(String nombreDeseado, ManejadorCliente manejador) {
        String nombre = nombreDeseado.trim();
        if (nombre.isEmpty()) nombre = "Cliente";

        nombre = nombre.replaceAll("[^a-zA-Z0-9_]", "");
        if (nombre.isEmpty()) nombre = "Cliente";

        if (clientesConectados.containsKey(nombre)) {
            int sufijo = 2;
            while (clientesConectados.containsKey(nombre + sufijo)) sufijo++;
            nombre = nombre + sufijo;
        }

        clientesConectados.put(nombre, manejador);
        return nombre;
    }

    static synchronized void desregistrarCliente(String nombre) {
        clientesConectados.remove(nombre);
    }

    static synchronized List<String> getNombresConectados() {
        return new ArrayList<>(clientesConectados.keySet());
    }

    static boolean enviarMensaje(String destino, String remitente, String texto) {
        ManejadorCliente dest = clientesConectados.get(destino);
        if (dest == null) return false;
        dest.recibirMensaje(remitente, texto);
        return true;
    }

    static int enviarATodos(String remitente, String texto) {
        int enviados = 0;
        for (Map.Entry<String, ManejadorCliente> entry : clientesConectados.entrySet()) {
            if (!entry.getKey().equals(remitente)) {
                entry.getValue().recibirMensaje(remitente, texto);
                enviados++;
            }
        }
        return enviados;
    }

    /**
     * Transfiere stock de un cliente a otro de forma atómica.
     * Retorna null si fue exitoso, o un mensaje de error si falló.
     */
    static synchronized String transferirStock(String remitente, String destino,
                                                String item, int cantidad) {
        ManejadorCliente clienteOrigen  = clientesConectados.get(remitente);
        ManejadorCliente clienteDestino = clientesConectados.get(destino);

        if (clienteDestino == null) {
            return "[ERROR] El cliente \"" + destino + "\" no existe o no está conectado.";
        }
        if (clienteOrigen == null) {
            return "[ERROR] Error interno: remitente no encontrado.";
        }

        // Verificar que el remitente tiene suficiente stock
        String errorStock = clienteOrigen.quitarStock(item, cantidad);
        if (errorStock != null) return errorStock;

        // Agregar al destinatario
        clienteDestino.agregarStock(item, cantidad);

        // Notificar al destinatario con un push
        String timestamp = SDF_HORA.format(new Date());
        clienteDestino.recibirNotificacion(
            "\n[TRANSFER de " + remitente + " | " + timestamp + "] "
            + "Recibiste " + cantidad + " unidad(es) de \"" + item + "\"."
        );

        // Registrar en historial global
        String registro = remitente + " → " + destino + ": " + cantidad + "x " + item;
        historialStock.add("[" + SDF_HORA.format(new Date()) + "] " + registro);
        log("[TRANSFER] " + registro);

        return null; // éxito
    }

    static List<String> getHistorial()      { return historial; }
    static List<String> getHistorialStock() { return historialStock; }
    static int getTotalConexiones()          { return totalConexiones; }
    static long getTiempoInicio()            { return tiempoInicio; }

    // ─────────────────────────────────────────────────────────────────────────
    //  PARSER MATEMÁTICO
    // ─────────────────────────────────────────────────────────────────────────

    static String evaluarExpresion(String expresion) {
        try {
            expresion = expresion.replaceAll("\\s+", "");
            double resultado = parsear(expresion, new int[]{0});
            if (resultado == Math.floor(resultado) && !Double.isInfinite(resultado)) {
                return String.valueOf((long) resultado);
            }
            return String.format("%.4f", resultado);
        } catch (Exception e) {
            return "ERROR: " + e.getMessage();
        }
    }

    private static double parsear(String expr, int[] pos) { return parseAdicion(expr, pos); }

    private static double parseAdicion(String expr, int[] pos) {
        double r = parseMultiplicacion(expr, pos);
        while (pos[0] < expr.length() &&
               (expr.charAt(pos[0]) == '+' || expr.charAt(pos[0]) == '-')) {
            char op = expr.charAt(pos[0]++);
            double d = parseMultiplicacion(expr, pos);
            r = (op == '+') ? r + d : r - d;
        }
        return r;
    }

    private static double parseMultiplicacion(String expr, int[] pos) {
        double r = parseAtomo(expr, pos);
        while (pos[0] < expr.length() &&
               (expr.charAt(pos[0]) == '*' || expr.charAt(pos[0]) == '/')) {
            char op = expr.charAt(pos[0]++);
            double d = parseAtomo(expr, pos);
            if (op == '*') r *= d;
            else {
                if (d == 0) throw new ArithmeticException("División por cero");
                r /= d;
            }
        }
        return r;
    }

    private static double parseAtomo(String expr, int[] pos) {
        if (pos[0] < expr.length() && expr.charAt(pos[0]) == '(') {
            pos[0]++;
            double r = parseAdicion(expr, pos);
            if (pos[0] < expr.length() && expr.charAt(pos[0]) == ')') pos[0]++;
            return r;
        }
        if (pos[0] < expr.length() && expr.charAt(pos[0]) == '-') {
            pos[0]++;
            return -parseAtomo(expr, pos);
        }
        int inicio = pos[0];
        while (pos[0] < expr.length() &&
               (Character.isDigit(expr.charAt(pos[0])) || expr.charAt(pos[0]) == '.')) {
            pos[0]++;
        }
        if (inicio == pos[0]) throw new RuntimeException("carácter inesperado en pos " + pos[0]);
        return Double.parseDouble(expr.substring(inicio, pos[0]));
    }
}


// =============================================================================
//  MANEJADOR DE CLIENTE
// =============================================================================

class ManejadorCliente implements Runnable {

    private final Socket socket;
    private final int numConexion;
    private String nombreUsuario = null;
    private PrintWriter salida;

    // ── Inventario de stock propio (item -> cantidad) ─────────────────────────
    // ConcurrentHashMap para que transferirStock() (que viene de otro hilo) sea seguro
    private final ConcurrentHashMap<String, Integer> inventario = new ConcurrentHashMap<>();

    ManejadorCliente(Socket socket, int numConexion) {
        this.socket      = socket;
        this.numConexion = numConexion;
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  Runnable
    // ─────────────────────────────────────────────────────────────────────────

    @Override
    public void run() {
        try (
            BufferedReader entrada = new BufferedReader(
                new InputStreamReader(socket.getInputStream()));
            PrintWriter pw = new PrintWriter(socket.getOutputStream(), true)
        ) {
            this.salida = pw;

            enviarLinea("╔══════════════════════════════════════════════════════╗");
            enviarLinea("║        Bienvenido a MathBot Server v4.0              ║");
            enviarLinea("║  Por favor registrate con: HELLO \"tuNombre\"          ║");
            enviarLinea("╚══════════════════════════════════════════════════════╝");
            enviarFin();

            String linea;
            while ((linea = entrada.readLine()) != null) {

                String cmd = linea.trim();

                if (nombreUsuario == null) {
                    if (cmd.toUpperCase().startsWith("HELLO")) {
                        procesarHello(cmd);
                    } else {
                        enviarLinea("[ERROR] Primero debes registrarte: HELLO \"tuNombre\"");
                        enviarFin();
                    }
                    continue;
                }

                ServidorMultihilo.log("[" + nombreUsuario + "] >> " + cmd);
                String respuesta = procesarComando(cmd);
                enviarLinea(respuesta);
                enviarFin();

                if (cmd.equalsIgnoreCase("EXIT")) {
                    ServidorMultihilo.log("[DESCONEXIÓN] " + nombreUsuario + " se desconectó.");
                    break;
                }
            }

        } catch (IOException e) {
            ServidorMultihilo.log("[ERROR] Fallo con conexión #" + numConexion + ": " + e.getMessage());
        } finally {
            if (nombreUsuario != null) {
                ServidorMultihilo.desregistrarCliente(nombreUsuario);
                ServidorMultihilo.log("[INFO] " + nombreUsuario + " eliminado del registro.");
            }
            try { socket.close(); } catch (IOException ignored) {}
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  HELLO
    // ─────────────────────────────────────────────────────────────────────────

    private void procesarHello(String cmd) {
        int inicio = cmd.indexOf('"');
        int fin    = cmd.lastIndexOf('"');

        String nombreDeseado = "Cliente";
        if (inicio != -1 && fin != -1 && inicio != fin) {
            nombreDeseado = cmd.substring(inicio + 1, fin).trim();
        }

        nombreUsuario = ServidorMultihilo.registrarCliente(nombreDeseado, this);

        ServidorMultihilo.log("[NUEVO CLIENTE] Registrado como: " + nombreUsuario
                              + " (conexión #" + numConexion + ")");

        String aviso = nombreDeseado.equals(nombreUsuario)
                ? ""
                : "\n[INFO] El nombre \"" + nombreDeseado
                  + "\" ya estaba en uso. Se te asignó: " + nombreUsuario;

        enviarLinea("╔══════════════════════════════════════════════════════════════╗");
        enviarLinea("║  ¡Bienvenido, " + pad(nombreUsuario, 48) + "║");
        enviarLinea("╠══════════════════════════════════════════════════════════════╣");
        enviarLinea("║  COMANDOS DISPONIBLES:                                       ║");
        enviarLinea("║  HELLO \"nombre\"          Registrar/cambiar nombre            ║");
        enviarLinea("║  DATETIME               Fecha y hora actual                 ║");
        enviarLinea("║  RESOLVE \"expr\"          Calcular expresión matemática        ║");
        enviarLinea("║  LIST                   Listar clientes conectados           ║");
        enviarLinea("║  MSG *Nombre \"texto\"     Enviar mensaje privado              ║");
        enviarLinea("║  MSG *ALL \"texto\"        Enviar mensaje a todos              ║");
        enviarLinea("║  HISTORY                Historial de cálculos               ║");
        enviarLinea("║  STATUS                 Estado del servidor                 ║");
        enviarLinea("║  STOCK ADD \"item\" cant   Agregar stock a tu inventario        ║");
        enviarLinea("║  STOCK REMOVE \"item\" cant Quitar stock de tu inventario       ║");
        enviarLinea("║  STOCK LIST             Ver tu inventario                   ║");
        enviarLinea("║  TRANSFER *Dest \"item\" cant  Transferir stock a otro cliente  ║");
        enviarLinea("║  EXIT                   Desconectarse                       ║");
        enviarLinea("╚══════════════════════════════════════════════════════════════╝");
        if (!aviso.isEmpty()) enviarLinea(aviso);
        enviarFin();
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  PROCESADOR DE COMANDOS
    // ─────────────────────────────────────────────────────────────────────────

    private String procesarComando(String cmd) {

        String cmdUp = cmd.toUpperCase();

        // DATETIME
        if (cmdUp.equals("DATETIME")) {
            return "[DATETIME] " + ServidorMultihilo.SDF_FECHORA.format(new Date());
        }

        // LIST
        if (cmdUp.equals("LIST")) {
            List<String> nombres = ServidorMultihilo.getNombresConectados();
            if (nombres.isEmpty()) return "[LIST] No hay clientes conectados.";
            StringBuilder sb = new StringBuilder(
                    "[LIST] Clientes conectados (" + nombres.size() + "):\n");
            for (int i = 0; i < nombres.size(); i++) {
                String n = nombres.get(i);
                sb.append("  ").append(i + 1).append(". ").append(n);
                if (n.equals(nombreUsuario)) sb.append(" (tú)");
                sb.append("\n");
            }
            return sb.toString().trim();
        }

        // RESOLVE "expr"
        if (cmdUp.startsWith("RESOLVE")) {
            int ini = cmd.indexOf('"'), fin = cmd.lastIndexOf('"');
            if (ini == -1 || fin == -1 || ini == fin)
                return "[ERROR] Formato: RESOLVE \"expresion\"";
            String expr   = cmd.substring(ini + 1, fin);
            String result = ServidorMultihilo.evaluarExpresion(expr);
            String entrada = nombreUsuario + " RESOLVE \"" + expr + "\" = " + result;
            ServidorMultihilo.getHistorial().add(entrada);
            ServidorMultihilo.log("[CALC] " + entrada);
            return "[RESULTADO] " + expr + " = " + result;
        }

        // MSG
        if (cmdUp.startsWith("MSG")) {
            return procesarMSG(cmd);
        }

        // HISTORY
        if (cmdUp.equals("HISTORY")) {
            List<String> hist = ServidorMultihilo.getHistorial();
            if (hist.isEmpty()) return "[HISTORY] No hay operaciones registradas aún.";
            StringBuilder sb = new StringBuilder("[HISTORY] Últimas operaciones:\n");
            int desde = Math.max(0, hist.size() - 10);
            for (int i = desde; i < hist.size(); i++) {
                sb.append("  ").append(i + 1).append(". ").append(hist.get(i)).append("\n");
            }
            return sb.toString().trim();
        }

        // STATUS
        if (cmdUp.equals("STATUS")) {
            long uptime    = (System.currentTimeMillis() - ServidorMultihilo.getTiempoInicio()) / 1000;
            int conectados = ServidorMultihilo.getNombresConectados().size();
            return "[STATUS] Servidor activo | Uptime: " + uptime + "s | "
                   + "Conexiones totales: " + ServidorMultihilo.getTotalConexiones() + " | "
                   + "Ahora conectados: " + conectados + " | "
                   + "Cálculos: " + ServidorMultihilo.getHistorial().size() + " | "
                   + "Transferencias: " + ServidorMultihilo.getHistorialStock().size();
        }

        // STOCK ...
        if (cmdUp.startsWith("STOCK")) {
            return procesarSTOCK(cmd);
        }

        // TRANSFER *Destino "item" cantidad
        if (cmdUp.startsWith("TRANSFER")) {
            return procesarTRANSFER(cmd);
        }

        // EXIT
        if (cmdUp.equals("EXIT")) {
            return "[SERVER] ¡Hasta luego, " + nombreUsuario + "! Conexión cerrada.";
        }

        return "[ERROR] Comando desconocido: \"" + cmd
               + "\". Escribe HELP o revisa los comandos disponibles.";
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  PROCESAR MSG
    // ─────────────────────────────────────────────────────────────────────────

    private String procesarMSG(String cmd) {
        int asterisco    = cmd.indexOf('*');
        int primerComilla = cmd.indexOf('"');

        if (asterisco == -1 || primerComilla == -1 || asterisco > primerComilla) {
            return "[ERROR] Formato: MSG *NombreDestino \"texto\"  o  MSG *ALL \"texto\"";
        }

        String destino = cmd.substring(asterisco + 1, primerComilla).trim();
        int ultimaComilla = cmd.lastIndexOf('"');
        if (primerComilla == ultimaComilla)
            return "[ERROR] Formato: MSG *NombreDestino \"texto\"";

        String texto = cmd.substring(primerComilla + 1, ultimaComilla).trim();
        if (texto.isEmpty()) return "[ERROR] El mensaje no puede estar vacío.";

        if (destino.equalsIgnoreCase("ALL")) {
            int enviados = ServidorMultihilo.enviarATodos(nombreUsuario, texto);
            ServidorMultihilo.log("[BROADCAST] " + nombreUsuario + " → ALL: " + texto);
            if (enviados == 0) return "[MSG] No hay otros clientes conectados actualmente.";
            return "[MSG] Mensaje enviado a todos (" + enviados + " cliente(s)).";
        }

        String[] destinos = destino.split(",");
        StringBuilder resultado = new StringBuilder();
        for (String d : destinos) {
            d = d.trim();
            if (d.isEmpty()) continue;
            boolean ok = ServidorMultihilo.enviarMensaje(d, nombreUsuario, texto);
            if (ok) {
                ServidorMultihilo.log("[MSG] " + nombreUsuario + " → " + d + ": " + texto);
                resultado.append("[MSG] Mensaje enviado a ").append(d).append(".\n");
            } else {
                resultado.append("[ERROR] El cliente \"").append(d)
                         .append("\" no existe o no está conectado.\n");
            }
        }
        return resultado.toString().trim();
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  PROCESAR STOCK
    // ─────────────────────────────────────────────────────────────────────────

    /**
     * Subcomandos:
     *   STOCK ADD "item" cantidad
     *   STOCK REMOVE "item" cantidad
     *   STOCK LIST
     */
    private String procesarSTOCK(String cmd) {

        String cmdUp = cmd.toUpperCase().trim();

        // ── STOCK LIST ────────────────────────────────────────────────────────
        if (cmdUp.equals("STOCK LIST") || cmdUp.equals("STOCK")) {
            if (inventario.isEmpty()) {
                return "[STOCK] Tu inventario está vacío.";
            }
            StringBuilder sb = new StringBuilder("[STOCK] Tu inventario:\n");
            List<String> items = new ArrayList<>(inventario.keySet());
            Collections.sort(items);
            for (int i = 0; i < items.size(); i++) {
                String it = items.get(i);
                sb.append("  ").append(i + 1).append(". ")
                  .append(it).append(": ").append(inventario.get(it))
                  .append(" unidad(es)\n");
            }
            return sb.toString().trim();
        }

        // ── STOCK ADD / REMOVE ────────────────────────────────────────────────
        // Formato: STOCK ADD "item" cantidad   /   STOCK REMOVE "item" cantidad
        boolean esAdd    = cmdUp.startsWith("STOCK ADD");
        boolean esRemove = cmdUp.startsWith("STOCK REMOVE");

        if (!esAdd && !esRemove) {
            return "[ERROR] Subcomando desconocido.\n"
                 + "  Uso: STOCK ADD \"item\" cantidad\n"
                 + "       STOCK REMOVE \"item\" cantidad\n"
                 + "       STOCK LIST";
        }

        // Extraer nombre del item (entre comillas)
        int iniComilla = cmd.indexOf('"');
        int finComilla = cmd.lastIndexOf('"');
        if (iniComilla == -1 || finComilla == -1 || iniComilla == finComilla) {
            return "[ERROR] Formato: STOCK " + (esAdd ? "ADD" : "REMOVE")
                 + " \"nombreItem\" cantidad";
        }

        String item = cmd.substring(iniComilla + 1, finComilla).trim();
        if (item.isEmpty()) return "[ERROR] El nombre del item no puede estar vacío.";

        // Extraer cantidad (token después de la última comilla)
        String resto = cmd.substring(finComilla + 1).trim();
        int cantidad;
        try {
            cantidad = Integer.parseInt(resto);
        } catch (NumberFormatException e) {
            return "[ERROR] La cantidad debe ser un número entero positivo. Ej: STOCK ADD \"Manzanas\" 50";
        }
        if (cantidad <= 0) return "[ERROR] La cantidad debe ser mayor a 0.";

        if (esAdd) {
            agregarStock(item, cantidad);
            ServidorMultihilo.log("[STOCK] " + nombreUsuario + " agregó " + cantidad + "x " + item);
            return "[STOCK] +" + cantidad + " \"" + item + "\" agregado. Total ahora: "
                   + inventario.get(item) + " unidad(es).";
        } else {
            // REMOVE
            String error = quitarStock(item, cantidad);
            if (error != null) return error;
            ServidorMultihilo.log("[STOCK] " + nombreUsuario + " quitó " + cantidad + "x " + item);
            int restante = inventario.getOrDefault(item, 0);
            return "[STOCK] -" + cantidad + " \"" + item + "\" removido. Restante: "
                   + restante + " unidad(es).";
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  PROCESAR TRANSFER
    // ─────────────────────────────────────────────────────────────────────────

    /**
     * Formato: TRANSFER *Destino "item" cantidad
     *
     * Ejemplo: TRANSFER *Ana "Manzanas" 10
     */
    private String procesarTRANSFER(String cmd) {

        // Buscar *
        int asterisco    = cmd.indexOf('*');
        int iniComilla   = cmd.indexOf('"');

        if (asterisco == -1 || iniComilla == -1 || asterisco > iniComilla) {
            return "[ERROR] Formato: TRANSFER *NombreDestino \"item\" cantidad\n"
                 + "  Ej: TRANSFER *Ana \"Manzanas\" 10";
        }

        // Extraer destino (entre * y la primera comilla)
        String destino = cmd.substring(asterisco + 1, iniComilla).trim();
        if (destino.isEmpty()) {
            return "[ERROR] Debes especificar un destinatario. Ej: TRANSFER *Ana \"Manzanas\" 10";
        }
        if (destino.equalsIgnoreCase(nombreUsuario)) {
            return "[ERROR] No puedes transferirte stock a ti mismo.";
        }

        // Extraer item (entre comillas)
        int finComilla = cmd.lastIndexOf('"');
        if (iniComilla == finComilla) {
            return "[ERROR] Formato: TRANSFER *NombreDestino \"item\" cantidad";
        }
        String item = cmd.substring(iniComilla + 1, finComilla).trim();
        if (item.isEmpty()) return "[ERROR] El nombre del item no puede estar vacío.";

        // Extraer cantidad (después de la última comilla)
        String resto = cmd.substring(finComilla + 1).trim();
        int cantidad;
        try {
            cantidad = Integer.parseInt(resto);
        } catch (NumberFormatException e) {
            return "[ERROR] La cantidad debe ser un número entero positivo.\n"
                 + "  Ej: TRANSFER *Ana \"Manzanas\" 10";
        }
        if (cantidad <= 0) return "[ERROR] La cantidad debe ser mayor a 0.";

        // Delegar al servidor (operación sincronizada y atómica)
        String error = ServidorMultihilo.transferirStock(nombreUsuario, destino, item, cantidad);
        if (error != null) return error;

        return "[TRANSFER] Transferiste " + cantidad + " unidad(es) de \""
               + item + "\" a " + destino + " exitosamente.";
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  OPERACIONES DE INVENTARIO (llamadas también desde ServidorMultihilo)
    // ─────────────────────────────────────────────────────────────────────────

    /** Agrega cantidad al item. Si no existe, lo crea. Thread-safe. */
    void agregarStock(String item, int cantidad) {
        inventario.merge(item, cantidad, Integer::sum);
    }

    /**
     * Quita cantidad del item.
     * Retorna null si fue exitoso, o un mensaje de error si no hay suficiente stock.
     * Thread-safe.
     */
    String quitarStock(String item, int cantidad) {
        Integer actual = inventario.get(item);
        if (actual == null || actual == 0) {
            return "[ERROR] No tenés \"" + item + "\" en tu inventario.";
        }
        if (actual < cantidad) {
            return "[ERROR] Stock insuficiente de \"" + item + "\". "
                 + "Tenés " + actual + " unidad(es), intentás quitar " + cantidad + ".";
        }
        if (actual - cantidad == 0) {
            inventario.remove(item);   // limpiar items con 0 unidades
        } else {
            inventario.put(item, actual - cantidad);
        }
        return null; // éxito
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  NOTIFICACIONES PUSH (llamadas desde otros hilos)
    // ─────────────────────────────────────────────────────────────────────────

    /** Mensaje privado push (MSG). */
    void recibirMensaje(String remitente, String texto) {
        String timestamp = ServidorMultihilo.SDF_HORA.format(new Date());
        enviarLinea("\n[MENSAJE de " + remitente + " | " + timestamp + "] " + texto);
        enviarFin();
    }

    /** Notificación genérica push (usado por TRANSFER). */
    void recibirNotificacion(String texto) {
        enviarLinea(texto);
        enviarFin();
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  UTILIDADES
    // ─────────────────────────────────────────────────────────────────────────

    private synchronized void enviarLinea(String linea) {
        if (salida != null) salida.println(linea);
    }

    private synchronized void enviarFin() {
        if (salida != null) salida.println("##END##");
    }

    private String pad(String s, int len) {
        if (s.length() >= len) return s.substring(0, len);
        return s + " ".repeat(len - s.length());
    }
}

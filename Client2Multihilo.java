import java.io.*;
import java.net.*;
import java.util.Scanner;

/**
 * CLIENTE MULTIHILO - MathBot Client v4.0
 *
 * Cliente de sockets que se conecta al MathBot Server v4.0.
 * Implementa un hilo receptor independiente para poder recibir mensajes
 * y notificaciones de transferencia de otros clientes en tiempo real.
 *
 * Comandos disponibles:
 *   HELLO "nombre"                  Registrar nombre de usuario
 *   DATETIME                        Fecha y hora del servidor
 *   RESOLVE "expr"                  Calcular expresión matemática
 *   LIST                            Ver clientes conectados
 *   MSG *Nombre "texto"             Mensaje privado a un cliente
 *   MSG *ALL "texto"                Mensaje a todos los clientes
 *   HISTORY                         Ver historial de cálculos
 *   STATUS                          Estado del servidor
 *   STOCK ADD "item" cantidad       Agregar stock a tu inventario
 *   STOCK REMOVE "item" cantidad    Quitar stock de tu inventario
 *   STOCK LIST                      Ver tu inventario actual
 *   TRANSFER *Destino "item" cant   Transferir stock a otro cliente
 *   EXIT                            Desconectarse
 */
public class ClienteMultihilo {

    private static final String HOST        = "localhost";
    private static final int    PUERTO      = 4000;
    private static final String FIN_MENSAJE = "##END##";

    private static volatile boolean corriendo = true;

    public static void main(String[] args) {

        System.out.println("╔══════════════════════════════════════╗");
        System.out.println("║     MATHBOT CLIENT v4.0              ║");
        System.out.println("╚══════════════════════════════════════╝");
        System.out.println("[CLIENT] Conectando a " + HOST + ":" + PUERTO + "...");

        try (
            Socket socket          = new Socket(HOST, PUERTO);
            BufferedReader entrada = new BufferedReader(
                new InputStreamReader(socket.getInputStream()));
            PrintWriter salida     = new PrintWriter(socket.getOutputStream(), true);
            Scanner teclado        = new Scanner(System.in)
        ) {
            System.out.println("[CLIENT] ¡Conectado exitosamente!\n");

            // ── Hilo receptor ────────────────────────────────────────────────
            // Lee respuestas y notificaciones push del servidor de forma continua.
            // Necesario porque el servidor puede enviar mensajes de otros clientes
            // (MSG) o notificaciones de transferencia (TRANSFER) en cualquier momento.
            Thread receptor = new Thread(() -> {
                try {
                    String linea;
                    while (corriendo && (linea = entrada.readLine()) != null) {
                        if (linea.equals(FIN_MENSAJE)) {
                            System.out.print("> ");
                            System.out.flush();
                        } else {
                            System.out.println("\r" + linea + "          ");
                        }
                    }
                } catch (IOException e) {
                    if (corriendo) {
                        System.err.println("\n[ERROR] Conexión cerrada por el servidor.");
                    }
                }
            });
            receptor.setDaemon(true);
            receptor.start();

            // ── Bucle principal ──────────────────────────────────────────────
            System.out.print("> ");
            while (corriendo && teclado.hasNextLine()) {
                String cmd = teclado.nextLine().trim();

                if (cmd.isEmpty()) {
                    System.out.print("> ");
                    continue;
                }

                if (cmd.equalsIgnoreCase("HELP")) {
                    mostrarAyuda();
                    System.out.print("> ");
                    continue;
                }

                salida.println(cmd);

                if (cmd.equalsIgnoreCase("EXIT")) {
                    corriendo = false;
                    Thread.sleep(300);
                    System.out.println("\n[CLIENT] Desconectado. ¡Hasta luego!");
                    break;
                }
            }

        } catch (ConnectException e) {
            System.err.println("[ERROR] No se pudo conectar al servidor.");
            System.err.println("        Asegurate de que ServidorMultihilo.java esté corriendo.");
        } catch (IOException | InterruptedException e) {
            System.err.println("[ERROR] " + e.getMessage());
        }
    }

    private static void mostrarAyuda() {
        System.out.println();
        System.out.println("  ┌─── Comandos disponibles ───────────────────────────────────────────┐");
        System.out.println("  │  HELLO \"nombre\"            Registrar/cambiar nombre de usuario      │");
        System.out.println("  │  DATETIME                 Fecha y hora actual del servidor         │");
        System.out.println("  │  RESOLVE \"expr\"            Calcular expresión matemática            │");
        System.out.println("  │                           Ej: RESOLVE \"(10+5)*3/2\"                 │");
        System.out.println("  │  LIST                     Ver clientes conectados                  │");
        System.out.println("  │  MSG *Nombre \"texto\"       Enviar mensaje privado                   │");
        System.out.println("  │  MSG *ALL \"texto\"          Enviar mensaje a todos                   │");
        System.out.println("  │  MSG *Ana,Bob \"texto\"      Enviar a múltiples destinatarios         │");
        System.out.println("  │  HISTORY                  Ver historial de cálculos               │");
        System.out.println("  │  STATUS                   Estado del servidor                     │");
        System.out.println("  ├─── Stock ───────────────────────────────────────────────────────── │");
        System.out.println("  │  STOCK ADD \"item\" cant     Agregar stock a tu inventario            │");
        System.out.println("  │                           Ej: STOCK ADD \"Manzanas\" 50              │");
        System.out.println("  │  STOCK REMOVE \"item\" cant  Quitar stock de tu inventario            │");
        System.out.println("  │                           Ej: STOCK REMOVE \"Manzanas\" 10           │");
        System.out.println("  │  STOCK LIST               Ver tu inventario actual                 │");
        System.out.println("  │  TRANSFER *Dest \"item\" cant Transferir stock a otro cliente        │");
        System.out.println("  │                           Ej: TRANSFER *Ana \"Manzanas\" 10          │");
        System.out.println("  ├─────────────────────────────────────────────────────────────────── │");
        System.out.println("  │  HELP                     Mostrar esta ayuda (local)               │");
        System.out.println("  │  EXIT                     Desconectarse                           │");
        System.out.println("  └────────────────────────────────────────────────────────────────────┘");
    }
}

package client;

import java.util.Scanner;

public class ClientMain {

    public static void main(String[] args) throws Exception {

        KVClient client = new KVClient();
        Scanner  sc     = new Scanner(System.in);

        System.out.println("====================================");
        System.out.println("  Raft Key-Value Store — Client");
        System.out.println("  Commands: PUT <key> <val> | GET <key> | LOG | EXIT");
        System.out.println("====================================");

        while (true) {
            System.out.print("\n> ");
            String line = sc.nextLine().trim();

            if (line.isEmpty()) continue;

            String[] parts = line.split("\\s+");
            String   cmd   = parts[0].toUpperCase();

            try {
                switch (cmd) {

                    case "PUT":
                        if (parts.length != 3) {
                            System.out.println("Usage: PUT <key> <value>");
                            break;
                        }
                        client.put(parts[1], parts[2]);
                        break;

                    case "GET":
                        if (parts.length != 2) {
                            System.out.println("Usage: GET <key>");
                            break;
                        }
                        client.get(parts[1]);
                        break;

                    case "LOG":
                        client.log();
                        break;

                    case "EXIT":
                        System.out.println("Client closed.");
                        System.exit(0);
                        break;

                    default:
                        System.out.println("Unknown command. Use: PUT <key> <val> | GET <key> | LOG | EXIT");
                }
            } catch (Exception e) {
                System.out.println("[Client] Error: " + e.getMessage());
            }
        }
    }
}
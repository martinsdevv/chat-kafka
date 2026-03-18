import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.Scanner;

public class ProducerApp {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        Scanner scanner = new Scanner(System.in);

        System.out.print("Digite seu nome: ");
        String username = scanner.nextLine();

        System.out.println("Bem Vindo ao C.H.A.T (digite 'sair' para encerrar)");

        while (true) {
            System.out.print("> ");
            String message = scanner.nextLine();

            if (message.equalsIgnoreCase("sair")) {
                break;
            }

            String formated = "[" + username + "]: " + message;
            ProducerRecord<String, String> record = new ProducerRecord<>("chat", formated);
            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    System.err.println("Erro ao enviar: " + exception.getMessage());
                }
            });
        }

        producer.close();
        scanner.close();
        System.out.println("C.H.A.T encerrado");
    }
}

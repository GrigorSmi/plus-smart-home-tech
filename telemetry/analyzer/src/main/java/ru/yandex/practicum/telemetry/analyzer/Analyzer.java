package ru.yandex.practicum.telemetry.analyzer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.context.ConfigurableApplicationContext;
import ru.yandex.practicum.telemetry.analyzer.kafka.HubEventProcessor;
import ru.yandex.practicum.telemetry.analyzer.kafka.SnapshotProcessor;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

@Slf4j
@SpringBootApplication
@ConfigurationPropertiesScan
public class Analyzer {

    public static void main(String[] args) {
        ConfigurableApplicationContext context = SpringApplication.run(Analyzer.class, args);

        HubEventProcessor hubEventProcessor = context.getBean(HubEventProcessor.class);
        SnapshotProcessor snapshotProcessor = context.getBean(SnapshotProcessor.class);

        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch finished = new CountDownLatch(2);

        Thread hubEventsThread = new Thread(
                () -> runProcessor(hubEventProcessor, "HubEventProcessor", context, failure, finished),
                "HubEventHandlerThread");
        Thread snapshotsThread = new Thread(
                () -> runProcessor(snapshotProcessor, "SnapshotProcessor", context, failure, finished),
                "SnapshotProcessorThread");

        hubEventsThread.start();
        snapshotsThread.start();

        try {
            finished.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            failure.compareAndSet(null, e);
            context.close();
        }

        if (failure.get() != null) {
            log.error("Analyzer завершается с ошибкой", failure.get());
            System.exit(1);
        }
    }

    private static void runProcessor(Runnable processor, String name, ConfigurableApplicationContext context,
                                     AtomicReference<Throwable> failure, CountDownLatch finished) {
        try {
            processor.run();
        } catch (Throwable t) {
            log.error("Цикл {} завершился с ошибкой", name, t);
            if (failure.compareAndSet(null, t)) {
                try {
                    context.close();
                } catch (Exception closeException) {
                    log.error("Не удалось закрыть контекст Spring", closeException);
                }
            }
        } finally {
            finished.countDown();
        }
    }
}

package com.example.demo.service;
 
import com.fasterxml.jackson.databind.ObjectMapper;
import com.example.demo.model.Ride;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;
 
import java.util.*;
 
@Component
public class RideStreams {
 
    private final ObjectMapper mapper = new ObjectMapper();
 
    @Bean
    public KStream<String, String> processStream(StreamsBuilder builder) {
 
        KStream<String, String> raw = builder.stream("Topic1");
 
        raw.peek((k, v) -> System.out.println("GOT: " + v));
 
        // Встановлюємо ключ = дата
        KStream<String, String> byDate = raw
            .filter((k, v) -> v != null && v.contains("tripId"))
            .selectKey((k, v) -> {
                try {
                    Ride ride = mapper.readValue(v, Ride.class);
                    return ride.getDate();
                } catch (Exception e) {
                    return "unknown";
                }
            });
 
        // a) Середня тривалість поїздки на день
        byDate.groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
            .aggregate(
                () -> "0,0",
                (date, v, acc) -> {
                    try {
                        Ride r = mapper.readValue(v, Ride.class);
                        String[] parts = acc.split(",");
                        long sum = Long.parseLong(parts[0]) + (r.getDuration() != null ? r.getDuration() : 0);
                        long cnt = Long.parseLong(parts[1]) + 1;
                        return sum + "," + cnt;
                    } catch (Exception e) { return acc; }
                },
                Materialized.with(Serdes.String(), Serdes.String())
            )
            .toStream()
            .mapValues(acc -> {
                try {
                    String[] p = acc.split(",");
            
                    if (p.length != 2)
                        return "{\"avgDuration\":0}";
            
                    long sum = Long.parseLong(p[0].trim());
                    long cnt = Long.parseLong(p[1].trim());
            
                    double avg = cnt == 0 ? 0 : (double) sum / cnt;
            
                    return String.format("{\"avgDuration\": %.2f}", avg);
            
                } catch (Exception e) {
                    System.out.println("Bad aggregate value: " + acc);
                    return "{\"avgDuration\":0}";
                }
            })
            .peek((k, v) -> System.out.println("AVG [" + k + "]: " + v))
            .to("avg-duration-per-day");
 
        // b) Кількість поїздок на день
        byDate.groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
            .count(Materialized.with(Serdes.String(), Serdes.Long()))
            .toStream()
            .mapValues(cnt -> "{\"count\": " + cnt + "}")
            .peek((k, v) -> System.out.println("COUNT [" + k + "]: " + v))
            .to("trip-count-per-day");
 
        // c) Найпопулярніша початкова станція на день
        byDate.groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
            .aggregate(
                () -> "{}",
                (date, v, acc) -> {
                    try {
                        Ride r = mapper.readValue(v, Ride.class);
                        String station = r.getStartStation();
                        if (station == null) return acc;
                        Map<String, Integer> counts = acc.equals("{}")
                            ? new HashMap<>() : mapper.readValue(acc, Map.class);
                        counts.merge(station, 1, Integer::sum);
                        return mapper.writeValueAsString(counts);
                    } catch (Exception e) { return acc; }
                },
                Materialized.with(Serdes.String(), Serdes.String())
            )
            .toStream()
            .mapValues(acc -> {
                try {
                    if (acc.equals("{}")) return "{\"topStartStation\": null}";
                    Map<String, Integer> counts = mapper.readValue(acc, Map.class);
                    String top = counts.entrySet().stream()
                        .max(Map.Entry.comparingByValue())
                        .map(Map.Entry::getKey).orElse(null);
                    return "{\"topStartStation\": \"" + top + "\"}";
                } catch (Exception e) { return acc; }
            })
            .peek((k, v) -> System.out.println("TOP_START [" + k + "]: " + v))
            .to("top-start-station-per-day");
 
        // d) Топ-3 станцій (старт + кінець) на день
        byDate.groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
            .aggregate(
                () -> "{}",
                (date, v, acc) -> {
                    try {
                        Ride r = mapper.readValue(v, Ride.class);
                        Map<String, Integer> counts = acc.equals("{}")
                            ? new HashMap<>() : mapper.readValue(acc, Map.class);
                        if (r.getStartStation() != null)
                            counts.merge(r.getStartStation(), 1, Integer::sum);
                        if (r.getEndStation() != null)
                            counts.merge(r.getEndStation(), 1, Integer::sum);
                        return mapper.writeValueAsString(counts);
                    } catch (Exception e) { return acc; }
                },
                Materialized.with(Serdes.String(), Serdes.String())
            )
            .toStream()
            .mapValues(acc -> {
                try {
                    if (acc.equals("{}")) return "{\"top3Stations\": []}";
                    Map<String, Integer> counts = mapper.readValue(acc, Map.class);
                    List<String> top3 = counts.entrySet().stream()
                        .sorted(Map.Entry.<String, Integer>comparingByValue().reversed())
                        .limit(3)
                        .map(Map.Entry::getKey)
                        .toList();
                    return "{\"top3Stations\": " + mapper.writeValueAsString(top3) + "}";
                } catch (Exception e) { return acc; }
            })
            .peek((k, v) -> System.out.println("TOP3 [" + k + "]: " + v))
            .to("top3-stations-per-day");
 
        return raw;
    }
}
 
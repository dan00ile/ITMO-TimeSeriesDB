package org.tsdb.cluster.router;

import io.grpc.Channel;
import java.util.List;

/**
 * То, что нужно стороне чтения роутера от таблицы шардов: какие шарды есть и куда слать чтение.
 * Реализует {@code ShardTable} (роль A); до него — заглушка в тестах.
 *
 * <p>Каналы живут всё время работы роутера; stub с дедлайном {@link ShardQueries} создаёт сам на каждый
 * вызов. Реализация потокобезопасна.
 */
public interface ShardReads {
    /** Все шарды кольца. Запрос уходит на каждый. */
    List<String> shardIds();

    /**
     * Узлы шарда для чтения в порядке попыток, не пусто. Первый — предпочтительный (лидер или
     * round-robin по {@code [leader] + replicas} при {@code read_from_replicas}), дальше — остальные узлы
     * шарда: если первый недоступен (упал лидер, идут выборы из лабы 4), чтение уходит на следующий.
     */
    List<Channel> readChannels(String shardId);
}

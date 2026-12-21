package org.tsdb.cluster.router;

import java.util.ArrayList;
import java.util.List;

import org.tsdb.model.Label;
import org.tsdb.model.Labels;
import org.tsdb.model.Matcher;
import org.tsdb.model.Query;
import org.tsdb.model.QueryResult;
import org.tsdb.model.Sample;
import org.tsdb.model.SeriesResult;
import org.tsdb.proto.QueryRequest;
import org.tsdb.proto.QueryResponse;
import org.tsdb.proto.TimeSeries;

// Преобразования для запросов роутера к шардам. ProtoMapper из tsdb-server отсюда не виден:
// tsdb-server сам зависит от tsdb-cluster.
final class RouterProtoMapper {
    private RouterProtoMapper() {}

    // Сырой запрос к шарду: те же matchers и диапазон, без агрегации — агрегирует роутер.
    static QueryRequest rawRequest(Query query) {
        QueryRequest.Builder b = QueryRequest.newBuilder()
                .setStartMs(query.start())
                .setEndMs(query.end());
        for (Matcher m : query.matchers()) {
            b.addMatchers(toProto(m));
        }
        return b.build();
    }

    static org.tsdb.proto.Matcher toProto(Matcher matcher) {
        org.tsdb.proto.Matcher.Builder b = org.tsdb.proto.Matcher.newBuilder().setName(matcher.name());
        switch (matcher) {
            case Matcher.Eq m -> b.setType(org.tsdb.proto.Matcher.Type.EQ).setValue(m.value());
            case Matcher.NotEq m -> b.setType(org.tsdb.proto.Matcher.Type.NEQ).setValue(m.value());
            case Matcher.Regex m -> b.setType(org.tsdb.proto.Matcher.Type.RE).setValue(m.pattern());
            case Matcher.NotRegex m -> b.setType(org.tsdb.proto.Matcher.Type.NRE).setValue(m.pattern());
        }
        return b.build();
    }

    static QueryResult toModel(QueryResponse response) {
        List<SeriesResult> series = new ArrayList<>(response.getSeriesCount());
        for (TimeSeries ts : response.getSeriesList()) {
            List<Sample> samples = new ArrayList<>(ts.getSamplesCount());
            for (org.tsdb.proto.Sample s : ts.getSamplesList()) {
                samples.add(new Sample(s.getTimestampMs(), s.getValue()));
            }
            series.add(new SeriesResult(labels(ts.getLabelsList()), samples));
        }
        return new QueryResult(series);
    }

    // Конструктор Labels сортирует лейблы: порядок в ответе шарда не важен.
    static Labels labels(List<org.tsdb.proto.Label> proto) {
        List<Label> labels = new ArrayList<>(proto.size());
        for (org.tsdb.proto.Label l : proto) {
            labels.add(new Label(l.getName(), l.getValue()));
        }
        return new Labels(labels);
    }
}

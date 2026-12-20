package org.tsdb.cluster;

import java.util.ArrayList;
import java.util.List;
import org.tsdb.model.Label;
import org.tsdb.model.Labels;
import org.tsdb.wal.WalPosition;
import org.tsdb.wal.WalRecord;

public final class ClusterProtoMapper {
    private ClusterProtoMapper() {}

    public static org.tsdb.proto.WalPosition toProto(WalPosition position) {
        return org.tsdb.proto.WalPosition.newBuilder()
                .setSegment(position.segment())
                .setOffset(position.offset())
                .build();
    }

    public static WalPosition position(org.tsdb.proto.WalPosition position) {
        return new WalPosition(position.getSegment(), position.getOffset());
    }

    public static org.tsdb.proto.WalEntry toProto(org.tsdb.wal.WalEntry entry) {
        org.tsdb.proto.WalEntry.Builder result = org.tsdb.proto.WalEntry.newBuilder()
                .setPosition(toProto(entry.position()));
        switch (entry.record()) {
            case WalRecord.SeriesCreated created -> {
                org.tsdb.proto.SeriesCreated.Builder series = org.tsdb.proto.SeriesCreated.newBuilder()
                        .setSeriesId(created.id());
                for (Label label : created.labels().labels()) {
                    series.addLabels(org.tsdb.proto.Label.newBuilder()
                            .setName(label.name()).setValue(label.value()));
                }
                result.setSeriesCreated(series);
            }
            case WalRecord.Samples samples -> {
                org.tsdb.proto.SampleBatch.Builder batch = org.tsdb.proto.SampleBatch.newBuilder();
                for (org.tsdb.wal.SampleEntry sample : samples.entries()) {
                    batch.addEntries(org.tsdb.proto.SampleEntry.newBuilder()
                            .setSeriesId(sample.seriesId())
                            .setTimestampMs(sample.timestamp())
                            .setValue(sample.value()));
                }
                result.setSamples(batch);
            }
        }
        return result.build();
    }

    public static org.tsdb.wal.WalEntry entry(org.tsdb.proto.WalEntry entry) {
        if (!entry.hasPosition() || entry.getRecordCase() == org.tsdb.proto.WalEntry.RecordCase.RECORD_NOT_SET) {
            throw new IllegalArgumentException("WAL entry must have a position and a record");
        }
        WalRecord record = switch (entry.getRecordCase()) {
            case SERIES_CREATED -> {
                org.tsdb.proto.SeriesCreated series = entry.getSeriesCreated();
                List<Label> labels = new ArrayList<>();
                for (org.tsdb.proto.Label label : series.getLabelsList()) {
                    labels.add(new Label(label.getName(), label.getValue()));
                }
                yield new WalRecord.SeriesCreated(series.getSeriesId(), new Labels(labels));
            }
            case SAMPLES -> {
                List<org.tsdb.wal.SampleEntry> samples = new ArrayList<>();
                for (org.tsdb.proto.SampleEntry sample : entry.getSamples().getEntriesList()) {
                    samples.add(new org.tsdb.wal.SampleEntry(
                            sample.getSeriesId(), sample.getTimestampMs(), sample.getValue()));
                }
                yield new WalRecord.Samples(samples);
            }
            case RECORD_NOT_SET -> throw new IllegalArgumentException("missing WAL record");
        };
        return new org.tsdb.wal.WalEntry(position(entry.getPosition()), record);
    }
}

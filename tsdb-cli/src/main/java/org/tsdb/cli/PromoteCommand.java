package org.tsdb.cli;

import io.grpc.ManagedChannel;
import java.io.PrintWriter;
import java.util.concurrent.Callable;
import org.tsdb.proto.Empty;
import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.ParentCommand;
import picocli.CommandLine.Spec;

@Command(name = "promote", description = "Сделать этот узел лидером. Старый лидер должен быть выключен.")
final class PromoteCommand implements Callable<Integer> {
    @ParentCommand Main root;
    @Spec CommandSpec spec;

    @Override
    public Integer call() {
        ManagedChannel channel = root.channel();
        try {
            root.replication(channel).promote(Empty.getDefaultInstance());
            PrintWriter out = spec.commandLine().getOut();
            out.println("promoted");
            out.flush();
            return 0;
        } finally {
            Main.close(channel);
        }
    }
}

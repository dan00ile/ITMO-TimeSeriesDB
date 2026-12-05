package org.tsdb.cli;

import io.grpc.ManagedChannel;
import java.io.PrintWriter;
import java.util.concurrent.Callable;
import org.tsdb.proto.SetLeaderRequest;
import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParentCommand;
import picocli.CommandLine.Spec;

@Command(name = "set-leader", description = "Переключить узел на нового лидера.")
final class SetLeaderCommand implements Callable<Integer> {
    @ParentCommand Main root;
    @Spec CommandSpec spec;
    @Option(names = "--leader-id", required = true) String leaderId;
    @Option(names = "--leader-addr", required = true) String leaderAddr;

    @Override
    public Integer call() {
        ManagedChannel channel = root.channel();
        try {
            root.replication(channel).setLeader(SetLeaderRequest.newBuilder()
                    .setLeaderId(leaderId).setLeaderAddr(leaderAddr).build());
            PrintWriter out = spec.commandLine().getOut();
            out.println("leader set to " + leaderId + " (" + leaderAddr + ")");
            out.flush();
            return 0;
        } finally {
            Main.close(channel);
        }
    }
}

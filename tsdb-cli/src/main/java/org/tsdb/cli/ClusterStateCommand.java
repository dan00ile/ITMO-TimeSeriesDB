package org.tsdb.cli;

import io.grpc.ManagedChannel;
import java.io.PrintWriter;
import java.util.concurrent.Callable;
import org.tsdb.proto.ClusterState;
import org.tsdb.proto.Empty;
import org.tsdb.proto.FollowerState;
import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.ParentCommand;
import picocli.CommandLine.Spec;

@Command(name = "cluster-state", description = "Показать лидера, подключения и отставание фолловеров.")
final class ClusterStateCommand implements Callable<Integer> {
    @ParentCommand Main root;
    @Spec CommandSpec spec;

    @Override
    public Integer call() {
        ManagedChannel channel = root.channel();
        try {
            ClusterState state = root.replication(channel).getClusterState(Empty.getDefaultInstance());
            PrintWriter out = spec.commandLine().getOut();
            out.printf("node %s (%s), leader %s (%s)%n",
                    state.getNodeId(), state.getRole(), state.getLeaderId(), state.getLeaderAddr());
            for (FollowerState follower : state.getFollowersList()) {
                String applied = follower.hasApplied()
                        ? follower.getApplied().getSegment() + ":" + follower.getApplied().getOffset() : "-";
                out.printf("%s  addr=%s connected=%s applied=%s lag_ms=%s%n",
                        follower.getId(), follower.getAddr(), follower.getConnected(), applied,
                        follower.getLagMs() == Long.MAX_VALUE ? "unknown" : follower.getLagMs());
            }
            out.flush();
            return 0;
        } finally {
            Main.close(channel);
        }
    }
}

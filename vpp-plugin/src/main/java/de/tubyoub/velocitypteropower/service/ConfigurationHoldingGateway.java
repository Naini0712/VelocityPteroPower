package de.tubyoub.velocitypteropower.service;

import com.velocitypowered.api.proxy.Player;
import java.lang.reflect.Method;
import java.util.concurrent.ScheduledExecutorService;

/** The only dependency on Velocity's private implementation API. No proxy or Netty
 * implementation classes are required at build time. Fail closed if unavailable. */
public interface ConfigurationHoldingGateway {
    record Transport(ScheduledExecutorService eventLoop, Runnable keepAlive) {}

    Transport open(Player player);

    static ConfigurationHoldingGateway velocity() {
        return player -> {
            try {
                Method getConnection = player.getClass().getMethod("getConnection");
                Method send = player.getClass().getMethod("sendKeepAlive");
                if (player.getClass().getMethod("getConnectedServer").invoke(player) != null
                        || player.getClass().getMethod("getConnectionInFlight").invoke(player) != null) {
                    throw new IllegalStateException("Backend connection already exists");
                }
                Object connection = getConnection.invoke(player);
                Object loop = connection.getClass().getMethod("eventLoop").invoke(connection);
                if (!(loop instanceof ScheduledExecutorService executor)) {
                    throw new IllegalStateException("Unsupported Velocity event loop");
                }
                return new Transport(executor, () -> {
                    try {
                        send.invoke(player);
                    } catch (ReflectiveOperationException e) {
                        throw new IllegalStateException("Velocity KeepAlive failed", e);
                    }
                });
            } catch (ReflectiveOperationException | LinkageError e) {
                throw new IllegalStateException("Configuration holding is unavailable on this Velocity build", e);
            }
        };
    }
}

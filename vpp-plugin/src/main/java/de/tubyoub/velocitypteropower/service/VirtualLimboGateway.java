package de.tubyoub.velocitypteropower.service;

import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.server.RegisteredServer;

/**
 * Transport boundary for an optional virtual waiting provider.
 * Implementations must marshal protocol operations onto the appropriate event loop.
 * Entry is only requested after the caller has completed admission checks.
 */
public interface VirtualLimboGateway {
    /** Release provider resources after session cleanup. */
    default void dispose() {}

    interface Session {
        /**
         * Initiates transfer, not confirmation of successful backend connection.
         */
        void transfer(RegisteredServer target);

        /** Terminates this virtual session without transferring to a backend. */
        void close();
    }

    /**
     * Begins asynchronous entry. The ready callback supplies a usable session.
     * Implementations must report failures and must not silently reroute.
     */
    void enter(Player player, EntryListener listener);

    interface EntryListener {
        void onReady(Session session);
        void onExit();
        void onFailure(Throwable failure);
    }
}

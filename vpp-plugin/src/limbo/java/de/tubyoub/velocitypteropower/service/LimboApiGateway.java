package de.tubyoub.velocitypteropower.service;

import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.server.RegisteredServer;
import net.elytrium.limboapi.api.Limbo;
import net.elytrium.limboapi.api.LimboFactory;
import net.elytrium.limboapi.api.LimboSessionHandler;
import net.elytrium.limboapi.api.chunk.Dimension;
import net.elytrium.limboapi.api.player.GameMode;
import net.elytrium.limboapi.api.player.LimboPlayer;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/** Optional typed adapter. Load only when LimboAPI is available. */
public final class LimboApiGateway implements VirtualLimboGateway {
    private final Limbo limbo;

    /** Resolve the installed provider without exposing LimboAPI types to the normal build. */
    public static LimboApiGateway fromProxy(com.velocitypowered.api.proxy.ProxyServer proxy) {
        Object provider = proxy.getPluginManager().getPlugin("limboapi")
                .flatMap(container -> container.getInstance())
                .orElseThrow(() -> new IllegalStateException("LimboAPI is not installed or initialized"));
        if (!(provider instanceof LimboFactory factory)) {
            throw new IllegalStateException("Installed LimboAPI does not implement the expected LimboFactory");
        }
        return new LimboApiGateway(factory);
    }

    public LimboApiGateway(LimboFactory factory) {
        Objects.requireNonNull(factory);
        var world = factory.createVirtualWorld(Dimension.OVERWORLD, 0.5, 65, 0.5, 0, 0);
        var floor = factory.createSimpleBlock("minecraft:stone");
        for (int x = -4; x <= 4; x++) {
            for (int z = -4; z <= 4; z++) {
                world.setBlock(x, 64, z, floor);
            }
        }
        world.fillSkyLight(15);
        world.fillBlockLight(15);
        limbo = factory.createLimbo(world).setName("VPP Virtual Waiting")
                .setGameMode(GameMode.ADVENTURE).setWorldTime(6000)
                .setViewDistance(2).setSimulationDistance(2);
    }

    @Override
    public void enter(Player player, EntryListener listener) {
        Objects.requireNonNull(player);
        Objects.requireNonNull(listener);
        var terminal = new AtomicBoolean();
        var ready = new AtomicBoolean();
        try {
            limbo.spawnPlayer(player, new LimboSessionHandler() {
                @Override
                public void onSpawn(Limbo server, LimboPlayer virtualPlayer) {
                    if (terminal.get() || !ready.compareAndSet(false, true)) return;
                    try {
                        virtualPlayer.disableFalling();
                        listener.onReady(new Session() {
                            private final AtomicBoolean requested = new AtomicBoolean();

                            @Override
                            public void transfer(RegisteredServer target) {
                                Objects.requireNonNull(target);
                                if (terminal.get() || !requested.compareAndSet(false, true)) {
                                    throw new IllegalStateException("Virtual session unavailable");
                                }
                                virtualPlayer.disconnect(target);
                            }

                            @Override
                            public void close() {
                                if (!terminal.get() && requested.compareAndSet(false, true)) {
                                    // LimboPlayer.disconnect() may reconnect to the previous backend.
                                    // Cancellation must terminate the client connection instead.
                                    if (player.isActive()) {
                                        player.disconnect(net.kyori.adventure.text.Component.text("Virtual waiting ended."));
                                    }
                                }
                            }
                        });
                    } catch (RuntimeException failure) {
                        if (terminal.compareAndSet(false, true)) listener.onFailure(failure);
                        player.disconnect(net.kyori.adventure.text.Component.text("Virtual waiting failed."));
                    }
                }

                @Override
                public void onDisconnect() {
                    if (terminal.compareAndSet(false, true)) listener.onExit();
                }
            });
        } catch (RuntimeException failure) {
            if (terminal.compareAndSet(false, true)) listener.onFailure(failure);
        }
    }

    /** Call after all active sessions have been terminated. */
    public void dispose() {
        limbo.dispose();
    }
}

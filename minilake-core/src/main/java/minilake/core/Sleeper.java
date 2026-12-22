package minilake.core;

/** Sleeps for a set time in milliseconds */
public interface Sleeper {
    /** @throws InterruptedException if another thread interrupts sleeping thread */
    void sleep(long time) throws InterruptedException;
}

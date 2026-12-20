package minilake.core;

/** What {@link Table#append} did with a batch. Either way, the batch's events are in the table. */
public sealed interface AppendResult {

    /** This call saved the batch, in this table version. */
    record Saved(long version) implements AppendResult {}

    /** An earlier commit holds this batch, so this call added nothing. */
    record AlreadySaved() implements AppendResult {}
}

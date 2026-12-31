/** Frames of one subscription, applied in the order in which the server made them. */
import type { ProtocolV2Frame } from '../streamingTypes';

/** How long a frame that came too early waits for the ones before it. */
export const MISSING_FRAME_MS = 1000;

/**
 * Answers to commands and the stream take different ways, so frames can overtake each other. A complete frame is taken
 * if it is newer than what is shown, a patch only on the very state that it was made from, and a heartbeat only for
 * what is shown. What comes too early waits; what comes too late, or from another subscription, is dropped.
 */
export class FrameOrder {
    private id: string | null = null;
    private seq = 0;
    private early = new Map<number, ProtocolV2Frame>();
    private beat: ProtocolV2Frame | null = null;
    private timer: ReturnType<typeof setTimeout> | null = null;

    public constructor(
        private readonly apply: (frame: ProtocolV2Frame) => void,
        /** Ask for a complete frame: one is missing. */
        private readonly resync: () => void,
    ) {}

    /** The number of the last frame that was applied. */
    public get applied(): number {
        return this.seq;
    }

    /** Start with another subscription, or with none. */
    public reset(id: string | null): void {
        this.id = id;
        this.seq = 0;
        this.forget();
    }

    public take(frame: ProtocolV2Frame): void {
        if (frame.subscriptionId && this.id && frame.subscriptionId !== this.id) return;
        const { type, seq, baseSeq } = frame;
        if (typeof seq !== 'number') {
            this.apply(frame);
            return;
        }
        if (type === 'SNAPSHOT' ? seq > this.seq : (type === 'PATCH' && baseSeq === this.seq)) {
            this.show(frame, seq);
        } else if (type === 'PATCH' && typeof baseSeq === 'number' && baseSeq > this.seq) {
            this.early.set(baseSeq, frame);
        } else if (type === 'HEARTBEAT' && seq >= this.seq) {
            this.beat = frame;
        }
        this.goOn();
    }

    private show(frame: ProtocolV2Frame, seq: number): void {
        this.seq = seq;
        this.apply(frame);
    }

    private goOn(): void {
        let next = this.early.get(this.seq);
        while (next) {
            this.early.delete(this.seq);
            this.show(next, next.seq as number);
            next = this.early.get(this.seq);
        }
        this.early.forEach((frame, base) => { if (base < this.seq) this.early.delete(base); });
        const { beat } = this;
        if (beat && (beat.seq as number) <= this.seq) {
            this.beat = null;
            if (beat.seq === this.seq) this.apply(beat);
        }
        if (this.early.size === 0 && !this.beat) {
            if (this.timer) clearTimeout(this.timer);
            this.timer = null;
        } else if (!this.timer) {
            this.timer = setTimeout(() => {
                this.timer = null;
                this.resync();
            }, MISSING_FRAME_MS);
        }
    }

    private forget(): void {
        this.early.clear();
        this.beat = null;
        if (this.timer) clearTimeout(this.timer);
        this.timer = null;
    }
}

import { beforeEach, describe, expect, it, vi } from 'vitest';
const history = vi.hoisted(() => ({ getMessage: vi.fn(), updateMessageContent: vi.fn() }));
vi.mock('../../../../api/chat/ChatHistoryServiceEnhanced', () => ({ ChatHistoryServiceEnhanced: history }));
import { isPreviewOnly, loadFullMessageContent } from './fullMessageContent';
import { saveBuilderDeck } from './builderDeckEditing';
import { useChatMessagesStore } from '../store/chatMessagesStore';
import type { ChatMessage } from '../types';

const deck = '<section class="slide"><h1>Original</h1></section>';
const whole = JSON.stringify({ text: `${'intro '.repeat(5000)}\n\`\`\`html\n${deck}\n\`\`\``, a2ui: { title: 'Keep' } });
const preview: ChatMessage = {
  id: 'r1', backendId: 'r1', type: 'result', timestamp: new Date(), jobId: 'job',
  content: JSON.stringify({ text: 'intro intro', a2ui: { title: 'Keep' } }), contentTruncated: true, contentLength: whole.length,
};

beforeEach(() => {
  vi.resetAllMocks();
  useChatMessagesStore.setState({ currentSessionId: 's', messagesBySession: { s: [preview] } });
  history.getMessage.mockResolvedValue({ id: 'r1', content: whole });
  history.updateMessageContent.mockResolvedValue(undefined);
});

describe('builder message previews', () => {
  it('reads a preview in full once and replaces it in the store', async () => {
    const [a, b] = await Promise.all([loadFullMessageContent(preview), loadFullMessageContent(preview)]);
    expect(a).toBe(whole);
    expect(b).toBe(whole);
    expect(history.getMessage).toHaveBeenCalledTimes(1);
    expect(history.getMessage).toHaveBeenCalledWith('r1');
    const stored = useChatMessagesStore.getState().getMessages('s')[0];
    expect(stored.content).toBe(whole);
    expect(stored.contentTruncated).toBe(false);
    expect(isPreviewOnly('r1')).toBe(false);
  });

  it('resolves a whole message without a read', async () => {
    const loaded = { ...preview, contentTruncated: false, content: whole };
    await expect(loadFullMessageContent(loaded)).resolves.toBe(whole);
    expect(history.getMessage).not.toHaveBeenCalled();
  });

  it('never writes a deck edit over the stored row from a preview', async () => {
    const edited = '<section class="slide"><h1>Edited</h1></section>';
    await saveBuilderDeck('s', 'team', 'r1', edited, deck);
    expect(history.getMessage).toHaveBeenCalledWith('r1');
    const written = history.updateMessageContent.mock.calls[0][1] as string;
    // The write carries the whole body (all of the answer text), not the preview.
    expect(written.length).toBeGreaterThan(whole.length - deck.length);
    expect(JSON.parse(written).text).toContain(edited);
    expect(JSON.parse(written).a2ui).toEqual({ title: 'Keep' });
  });
});

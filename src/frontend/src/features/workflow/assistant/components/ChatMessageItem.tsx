import React from 'react';
import {
  ListItem,
  ListItemAvatar,
  ListItemText,
  Box,
  Typography,
  Fade,
  Stack,
} from '@mui/material';
import { alpha, type Theme } from '@mui/material/styles';
import { ChatMessage } from '../types/index';
import { MessageContent } from './MessageRenderer';
import { stripAnsiEscapes, isMarkdown, isHtmlDocument } from '../utils/textProcessing';
import { GenieSpaceConfigPrompt } from '../GenieSpaceConfigPrompt';
import { UiSurfaceResult } from './UiSurfaceResult';
import { useBuilderResultSurface } from '../hooks/useBuilderResultSurface';
import BuilderRichText from './BuilderRichText';
import TruncatedContentNotice from './TruncatedContentNotice';
import { hasRichHtml } from '../utils/resultContent';
import { isDeck } from '../../../chat/utils/htmlDeck';
import { saveBuilderDeck } from '../utils/builderDeckEditing';
import { toSurface } from '../../../chat/utils/surfaceAdapter';
import type { ToolConfigNeededData } from '../../../../hooks/global/useCrewGenerationSSE';
import { extractResultText, normalizeResultMarkdown, parseJson, parseTraceJson } from './chatMessageItem/resultText';
import { resultTextSx } from './chatMessageItem/resultStyles';
import { generationResultOf } from './chatMessageItem/generationResult';
import { GenerationResultCard } from './chatMessageItem/GenerationResultCard';
import { MessageHeader } from './chatMessageItem/MessageHeaders';
import { MessageAvatar } from './chatMessageItem/MessageAvatar';
import { MessageActions } from './chatMessageItem/MessageActions';

interface ChatMessageItemProps {
  message: ChatMessage;
  onOpenLogs?: (jobId: string) => void;
  appearance?: 'default' | 'assistant-panel';
  dark?: boolean;
  sessionId?: string;
  groupId?: string;
  model?: string;
  showCatalogAction?: boolean;
}

type DeckEditor = (next: string, previous: string) => Promise<void>;

/** What every content renderer of one message needs. */
interface BodyContext {
  message: ChatMessage;
  panel: boolean;
  model?: string;
  editDeck?: DeckEditor;
  restyle: ReturnType<typeof useBuilderResultSurface>['restyle'];
}

const jsonBlockBaseSx = {
  fontFamily: 'monospace',
  fontSize: '0.875rem',
  overflow: 'auto',
  backgroundColor: (theme: Theme) => alpha(theme.palette.common.black, 0.05),
  borderRadius: 1,
  m: 0,
  maxWidth: '100%',
  width: '100%',
  boxSizing: 'border-box',
  minWidth: 0, // Critical for flex containers
  overflowX: 'auto', // Allow horizontal scrolling for wide content
  overflowY: 'auto',
} as const;

/** A result that is plain JSON (no answer text, no surface). */
const resultJsonSx = {
  ...jsonBlockBaseSx,
  maxHeight: '600px',
  p: 2,
  border: (theme: Theme) => `1px solid ${alpha(theme.palette.common.black, 0.1)}`,
  '& code': { display: 'block', whiteSpace: 'pre', wordBreak: 'normal', overflowWrap: 'normal' },
} as const;

/** A trace's JSON payload. */
const traceJsonSx = {
  ...jsonBlockBaseSx,
  maxHeight: '400px',
  p: 1,
  '& code': {
    display: 'block',
    whiteSpace: 'pre',
    wordBreak: 'normal', // Don't break words in JSON
    overflowWrap: 'normal', // Don't wrap in JSON
    minWidth: 'max-content', // Allow code to be as wide as needed
  },
} as const;

const JsonBlock: React.FC<{ value: unknown; sx: typeof resultJsonSx | typeof traceJsonSx }> = ({ value, sx }) => (
  <Box component="pre" sx={sx}>
    <code>{JSON.stringify(value, null, 2)}</code>
  </Box>
);

/**
 * The answer text of a result. A cut HTML document or deck would render
 * broken; a preview of one shows only the "Show full result" notice below
 * until the rest is loaded.
 */
const AnswerContent: React.FC<{ content: string; ctx: BodyContext }> = ({ content, ctx }) => {
  if (!hasRichHtml(content)) {
    return <MessageContent uniformTypography={ctx.panel} content={normalizeResultMarkdown(content)} />;
  }
  if (ctx.message.contentTruncated) return null;
  return (
    <BuilderRichText
      content={content}
      streaming={Boolean(ctx.message.isIntermediate)}
      onDeckChange={ctx.editDeck}
      model={ctx.model}
    />
  );
};

/**
 * A result message. A2UI surfaces render as their designed layout (like Chat
 * mode's preview), not as raw JSON. toSurface accepts the new envelope, a bare
 * surface, or an older legacy document (adapted) — one renderer for all. When
 * the envelope also carries the markdown answer ({text, a2ui}), show the answer
 * FIRST (plain, no card chrome) and the Generated UI card below it.
 */
const ResultBody: React.FC<{ content: string; ctx: BodyContext }> = ({ content, ctx }) => {
  const surface = toSurface(content);
  const answerText = extractResultText(content);
  if (surface) {
    return (
      <Box sx={{ width: '100%', maxWidth: '100%' }}>
        {answerText && (!hasRichHtml(answerText) || isDeck(answerText)) && (
          <Box data-testid="result-text" sx={{ ...resultTextSx, mb: 1.5 }}>
            <AnswerContent content={answerText} ctx={ctx} />
          </Box>
        )}
        <UiSurfaceResult surface={surface} messageId={ctx.message.id} jobId={ctx.message.jobId} onRestyle={ctx.restyle} />
      </Box>
    );
  }
  // Envelope / legacy {value} text without a surface: plain markdown. Other
  // JSON is shown formatted; anything else is the final answer markdown, as
  // plain content on the chat's default background — no border, no card chrome.
  const json = answerText ? null : parseJson(content);
  if (json) return <JsonBlock value={json.value} sx={resultJsonSx} />;
  return (
    <Box data-testid="result-text" sx={resultTextSx}>
      <AnswerContent content={answerText || content} ctx={ctx} />
    </Box>
  );
};

/** Content with no special shape: rich HTML from the assistant, quoted user HTML, or text. */
const PlainBody: React.FC<{ content: string; ctx: BodyContext }> = ({ content, ctx }) => {
  if (ctx.message.type === 'assistant' && hasRichHtml(content)) {
    return (
      <BuilderRichText
        content={content}
        streaming={Boolean(ctx.message.isIntermediate)}
        onDeckChange={ctx.editDeck}
        model={ctx.model}
      />
    );
  }
  // Preserve source rendering for user-authored HTML.
  if (isHtmlDocument(content)) {
    return <MessageContent uniformTypography={ctx.panel} content={'```html\n' + content + '\n```'} />;
  }
  return <MessageContent uniformTypography={ctx.panel} content={content} />;
};

const MessageBody: React.FC<{ resultContent: string; ctx: BodyContext }> = ({ resultContent, ctx }) => {
  const { message } = ctx;
  if (message.metadata?.type === 'genie_config_needed' && Array.isArray(message.metadata.configs)) {
    return <GenieSpaceConfigPrompt configs={message.metadata.configs as ToolConfigNeededData[]} />;
  }
  // Process content to remove ANSI codes
  const content = stripAnsiEscapes(resultContent);
  if (message.type === 'result') return <ResultBody content={content} ctx={ctx} />;
  const traceJson = message.type === 'trace' ? parseTraceJson(content) : null;
  if (traceJson) return <JsonBlock value={traceJson.value} sx={traceJsonSx} />;
  const generated = generationResultOf(message);
  if (generated) return <GenerationResultCard result={generated} />;
  return <PlainBody content={content} ctx={ctx} />;
};

/** Saving an edited deck back to the stored message — only for a finished, persisted one. */
function deckEditor(
  message: ChatMessage,
  sessionId: string | undefined,
  groupId: string | undefined,
  acceptContent: (content: string) => void,
): DeckEditor | undefined {
  if (!sessionId || !groupId || !message.backendId || message.isIntermediate) return undefined;
  return async (next: string, previous: string) => {
    acceptContent(await saveBuilderDeck(sessionId, groupId, message.id, next, previous));
  };
}

const listItemSx = (panel: boolean, panelUser: boolean) => ({
  flexDirection: 'row',
  justifyContent: panelUser ? 'flex-end' : 'flex-start',
  px: panel ? 0 : 2,
  gap: 1,
  py: 1.5,
  width: '100%',
  maxWidth: '100%',
  overflow: 'hidden',
  minWidth: 0, // Critical for flex containers
  '& > *': {
    minWidth: 0, // Ensure all children respect container width
  },
}) as const;

/** The message column; in the assistant panel the user's turn is a bubble. */
const bubbleSx = (panel: boolean, panelUser: boolean, dark: boolean) => ({
  flex: panelUser ? '0 1 auto' : 1,
  maxWidth: panel ? (panelUser ? '90%' : '100%') : 'calc(100% - 40px)',
  backgroundColor: panelUser ? (dark ? '#2B333D' : '#F2F4F7') : 'transparent',
  borderRadius: '16px',
  p: panelUser ? 1.5 : 0,
  mx: 0,
  overflow: 'hidden',
});

function contentColor(panel: boolean, dark: boolean, type: ChatMessage['type']): string {
  if (panel) return dark ? '#E8ECEF' : '#1B1F23';
  return type === 'user' ? 'primary.main' : 'text.primary';
}

const contentSx = (panel: boolean, dark: boolean, message: ChatMessage) => ({
  color: contentColor(panel, dark, message.type),
  wordBreak: 'break-word',
  whiteSpace: isMarkdown(stripAnsiEscapes(message.content)) ? 'normal' : 'pre-wrap',
  maxWidth: '100%',
  overflow: 'visible',
  fontWeight: message.type === 'result' ? 500 : 'normal', // Make result text slightly bolder
});

export const ChatMessageItem: React.FC<ChatMessageItemProps> = ({ message, onOpenLogs, appearance = 'default', dark = false, sessionId, groupId, model, showCatalogAction = true }) => {
  const { content: resultContent, restyle, acceptContent } = useBuilderResultSurface(message);
  const editDeck = deckEditor(message, sessionId, groupId, acceptContent);
  const panel = appearance === 'assistant-panel';
  const panelUser = panel && message.type === 'user';
  const ctx: BodyContext = { message, panel, model, editDeck, restyle };

  return (
    <Fade in={true} timeout={300}>
      <ListItem alignItems="flex-start" sx={listItemSx(panel, panelUser)}>
        <ListItemAvatar sx={{ minWidth: 'auto', display: panel ? 'none' : undefined }}>
          <MessageAvatar type={message.type} />
        </ListItemAvatar>
        <ListItemText
          sx={bubbleSx(panel, panelUser, dark)}
          primary={
            <Stack direction="column" spacing={1}>
              <MessageHeader message={message} panel={panel} onOpenLogs={onOpenLogs} />
              <Box sx={contentSx(panel, dark, message)}>
                <MessageBody resultContent={resultContent} ctx={ctx} />
              </Box>
              <TruncatedContentNotice message={message} />
              <MessageActions message={message} showCatalogAction={showCatalogAction} />
              <Typography variant="caption" color="text.secondary" sx={{ ml: 1, display: panel ? 'none' : undefined }}>
                {message.timestamp.toLocaleTimeString()}
              </Typography>
            </Stack>
          }
        />
      </ListItem>
    </Fade>
  );
};

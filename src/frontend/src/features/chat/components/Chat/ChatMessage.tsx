import React from 'react';
import type { TraceEntryData } from '../../types/traceEntry';
import type { ChatMessageProps } from './ChatMessage/types';
import { useMessageSurfaceState } from './ChatMessage/useMessageSurfaceState';
import { renderRichContent } from './ChatMessage/resultCards';
import { TraceMessage } from './ChatMessage/TraceMessage';
import { SystemMessage, UserMessage } from './ChatMessage/RoleMessages';
import { AssistantMessage } from './ChatMessage/AssistantMessage';

// Public surface of this module: other chat code imports these names from here.
export type { TraceEntryData } from '../../types/traceEntry';
export { GenerationCompleteCard } from './ChatMessage/GenerationCompleteCard';
export { formatDurationMs } from './ChatMessage/durationLabel';

const ChatMessageComponent: React.FC<ChatMessageProps> = (props) => {
  const { message } = props;
  const surface = useMessageSurfaceState(message);

  if (message.resultType === 'trace') {
    return <TraceMessage data={message.resultData as TraceEntryData} />;
  }
  if (message.role === 'system') {
    return <SystemMessage content={message.content} />;
  }
  if (message.role === 'user') {
    return <UserMessage message={message} />;
  }
  return (
    <AssistantMessage
      message={message}
      richContent={renderRichContent(message, props, surface)}
    />
  );
};

// Memoized: message objects keep their identity in the session store (appends
// concat, edits replace only the touched message) and the container passes
// stable callbacks — so a trace tick appending one message no longer re-renders
// (and re-parses markdown / re-walks A2UI trees for) the whole transcript.
export default React.memo(ChatMessageComponent);

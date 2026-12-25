import React from 'react';
import { Box, Divider, Typography } from '@mui/material';
import { hasChatDiagram } from '../chatDiagram';
import { ChatStyleResult } from '../ChatStyleResult';
import UCMVResultViewer, { isUCMVResult } from '../UCMVResultViewer';
import { UCMVResultWithAutoSave } from '../UCMVResultWithAutoSave';
import ValidatorResultViewer, { isValidatorResult } from '../ValidatorResultViewer';
import ConfigGenResultView, { isPipelineConfigResult } from '../ConfigGenResultView';
import ReevaluationResultViewer, { isReevaluationResult } from '../ReevaluationResultViewer';
import DriftResultViewer from '../drift/DriftResultViewer';
import { isDriftResult } from '../drift/driftResult';
import type { ResultValue } from '../../../../types/execution/result';
import type { ResultRenderContext } from './resultRenderContext';
import { SandboxedHTMLRenderer } from './SandboxedHTMLRenderer';
import { ResultDisplayValue, isHTML, isMarkdown } from './resultText';
import { renderPreValue, renderResultPaper, renderSingleValue, renderValueBody } from './resultViews';

type UcmvProp = Parameters<typeof UCMVResultViewer>[0]['result'];
type ValidatorProp = Parameters<typeof ValidatorResultViewer>[0]['result'];
type ReevaluationProp = Parameters<typeof ReevaluationResultViewer>[0]['result'];

/** The result as a whole, when it is a single JSON string value. */
function parseSingleJsonValue(content: Record<string, ResultValue>): object | null {
  const entries = Object.entries(content);
  if (entries.length !== 1) return null;
  const raw = entries[0][1];
  if (typeof raw !== 'string') return null;
  try {
    const inner: unknown = JSON.parse(raw);
    return typeof inner === 'object' && inner !== null ? inner : null;
  } catch {
    return null;
  }
}

/** A single JSON-string value holding a structured result. */
function renderWrappedStructure(inner: object, ctx: ResultRenderContext): React.ReactNode {
  // Before isUCMVResult: the drift report carries a `yaml` key for the deployer handoff.
  if (isDriftResult(inner)) return <DriftResultViewer result={inner} />;
  if (isUCMVResult(inner)) {
    const ucmv = inner as UcmvProp;
    return ctx.jobId
      ? <UCMVResultWithAutoSave result={ucmv} jobId={ctx.jobId} savedJobRef={ctx.autoSavedUcmvJobRef} onSave={ctx.onSaveUcmv} />
      : <UCMVResultViewer result={ucmv} />;
  }
  if (isValidatorResult(inner)) {
    return <ValidatorResultViewer result={inner as ValidatorProp} jobId={ctx.jobId} />;
  }
  if (isReevaluationResult(inner)) {
    return <ReevaluationResultViewer result={inner as ReevaluationProp} />;
  }
  if (isPipelineConfigResult(inner)) {
    return <ConfigGenResultView cfg={inner as Record<string, unknown>} jobId={ctx.jobId} />;
  }
  return null;
}

/** Structured results stored directly as the result object (UCMV, validator, config). */
function renderKnownStructure(parsed: Record<string, ResultValue>, ctx: ResultRenderContext): React.ReactNode {
  // Before isUCMVResult: the drift report carries a `yaml` key for the deployer handoff.
  if (isDriftResult(parsed)) return <DriftResultViewer result={parsed} />;

  // UCMV Builder result: structured metric-view display
  if (isUCMVResult(parsed)) {
    return <UCMVResultViewer result={parsed as UcmvProp} editable={!!ctx.jobId} onSave={ctx.jobId ? ctx.onSaveUcmv : undefined} />;
  }

  // UCMV Quality Validator result: green/amber/red quality report
  if (isValidatorResult(parsed)) {
    return <ValidatorResultViewer result={parsed as ValidatorProp} jobId={ctx.jobId} />;
  }

  // Pipeline Config Generator result: summary + downloadable extracted JSON
  if (isPipelineConfigResult(parsed)) {
    return <ConfigGenResultView cfg={parsed as Record<string, unknown>} jobId={ctx.jobId} />;
  }
  return null;
}

/** An entry whose value is a JSON string holding a drift, validator or UCMV result. */
function renderJsonEntry(value: ResultValue, ctx: ResultRenderContext): React.ReactNode | null {
  if (typeof value !== 'string' || !value.trim().startsWith('{')) return null;
  try {
    const innerParsed: unknown = JSON.parse(value);
    if (isDriftResult(innerParsed)) return <DriftResultViewer result={innerParsed} />;
    if (isValidatorResult(innerParsed)) {
      return <ValidatorResultViewer result={innerParsed as ValidatorProp} jobId={ctx.jobId} />;
    }
    if (isUCMVResult(innerParsed)) {
      return <UCMVResultViewer result={innerParsed as UcmvProp} />;
    }
  } catch { /* not JSON, fall through */ }
  return null;
}

function renderEntry(key: string, value: ResultValue, index: number, total: number, ctx: ResultRenderContext): React.ReactNode {
  return (
    <Box key={key} sx={{ mb: 3 }}>
      <Typography
        variant="subtitle1"
        sx={{
          color: 'primary.main',
          fontWeight: 700,
          mb: 1,
          letterSpacing: '0.01em'
        }}
      >
        {key}
      </Typography>
      {renderResultPaper(ctx.theme, renderJsonEntry(value, ctx) ?? renderValueBody(value, ctx))}
      {index < total - 1 && (
        <Divider sx={{ my: 3 }} />
      )}
    </Box>
  );
}

function renderObjectContent(content: Record<string, ResultValue>, ctx: ResultRenderContext): React.ReactNode {
  // A single JSON-string value wrapping a structured result
  const inner = parseSingleJsonValue(content);
  const wrapped = inner ? renderWrappedStructure(inner, ctx) : null;
  if (wrapped) return wrapped;

  const known = renderKnownStructure(content, ctx);
  if (known) return known;

  const entries = Object.entries(content);
  // If there's only one key called 'Value', render its content directly
  if (entries.length === 1 && entries[0][0].toLowerCase() === 'value') {
    return renderSingleValue(entries[0][1], ctx);
  }

  return entries.map(([key, value], index) => renderEntry(key, value, index, entries.length, ctx));
}

/**
 * A bare string (or other non-object) result. Unlike a keyed value it renders
 * markdown without the styled wrapper.
 */
function renderUnstructuredBody(content: unknown, ctx: ResultRenderContext): React.ReactNode {
  if (typeof content === 'string' && ctx.viewMode !== 'code' && hasChatDiagram(content)) {
    return <ChatStyleResult text={content} dark={ctx.isDarkMode} />;
  }
  if (typeof content === 'string' && isHTML(content) && ctx.viewMode === 'html') {
    return <SandboxedHTMLRenderer html={content} isFullscreen={ctx.isFullscreen} />;
  }
  if (typeof content === 'string' && isMarkdown(content) && !isHTML(content)) {
    return ctx.renderMarkdown(content, 'bare');
  }
  return renderPreValue(content, ctx.theme);
}

/** Renders the whole run result: structured viewers, keyed sections, or a single value. */
export function renderContent(content: ResultDisplayValue, ctx: ResultRenderContext): React.ReactNode {
  if (typeof content === 'object' && content !== null) {
    return renderObjectContent(content, ctx);
  }
  return renderResultPaper(ctx.theme, renderUnstructuredBody(content, ctx));
}


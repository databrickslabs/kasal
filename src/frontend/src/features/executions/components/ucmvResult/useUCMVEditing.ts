/** Edit state of the UC Metric View result viewer: YAML drafts, removed views, review notes, save. */
import { useCallback, useMemo, useState } from 'react';
import yaml from 'js-yaml';
import type { ReviewAnnotation, UntranslatableItem } from '../NonTranspiledPanel';
import type { UCMVResult } from '../ucmvResultTypes';
import { applyViewEdits, persistableReview, withoutKey } from './ucmvResultUtils';

type ResultChange = ((updated: UCMVResult) => void) | undefined;

/**
 * Non-transpiled review: the measures that weren't emitted, plus the reviewer's
 * triage annotations. Seeded from any persisted review on the result; edits are
 * held locally and flow up via onResultChange so a Save persists them.
 */
export const useReviewAnnotations = (result: UCMVResult, onResultChange: ResultChange) => {
  const untranslatableItems = useMemo<UntranslatableItem[]>(
    () => (Array.isArray(result.untranslatable_items) ? result.untranslatable_items : []),
    [result.untranslatable_items],
  );
  const [reviewAnnotations, setReviewAnnotations] = useState<Record<string, ReviewAnnotation>>(
    () => result.untranslatable_review ?? {},
  );
  const handleReviewChange = useCallback(
    (key: string, patch: Partial<ReviewAnnotation>) => {
      setReviewAnnotations((prev) => {
        const next = { ...prev, [key]: { ...prev[key], ...patch } };
        onResultChange?.({ ...result, untranslatable_review: persistableReview(next) });
        return next;
      });
    },
    [onResultChange, result],
  );
  return { untranslatableItems, reviewAnnotations, handleReviewChange };
};

type EditOverrides = { yamlEdits?: Record<string, string>; removed?: Set<string> };

/** Per-view YAML drafts (with their parse errors) and removed views, reported up as an edited result. */
export const useViewEdits = (result: UCMVResult, viewNames: string[], onResultChange: ResultChange) => {
  const [selected, setSelected] = useState(viewNames[0] ?? '');
  // Track which views are in edit mode (key → draft YAML string)
  const [editingYaml, setEditingYaml] = useState<Record<string, string>>({});
  // Track YAML parse errors per view
  const [yamlErrors, setYamlErrors] = useState<Record<string, string>>({});
  // Track which views have been removed
  const [removedViews, setRemovedViews] = useState<Set<string>>(new Set());

  // Build the current full result (with edits applied) for parent
  const buildEditedResult = useCallback(
    (overrides?: EditOverrides): UCMVResult =>
      applyViewEdits(result, viewNames, overrides?.yamlEdits ?? editingYaml, overrides?.removed ?? removedViews),
    [editingYaml, removedViews, viewNames, result]
  );

  // Start editing a view
  const handleStartEdit = (name: string) => {
    setEditingYaml((prev) => ({ ...prev, [name]: prev[name] ?? result.yaml[name] }));
  };

  // Stop editing (discard draft)
  const handleCancelEdit = (name: string) => {
    setEditingYaml((prev) => withoutKey(prev, name));
    setYamlErrors((prev) => withoutKey(prev, name));
  };

  // Update draft YAML
  const handleYamlChange = (name: string, value: string) => {
    // Validate YAML
    try {
      yaml.load(value);
      setYamlErrors((prev) => withoutKey(prev, name));
    } catch (e) {
      setYamlErrors((prev) => ({
        ...prev,
        [name]: e instanceof Error ? e.message : 'Invalid YAML',
      }));
    }

    const newEdits = { ...editingYaml, [name]: value };
    setEditingYaml(newEdits);
    onResultChange?.(buildEditedResult({ yamlEdits: newEdits }));
  };

  // Remove a view, selecting the next available one when it was selected
  const handleRemoveView = (name: string) => {
    const newRemoved = new Set(removedViews);
    newRemoved.add(name);
    setRemovedViews(newRemoved);
    const remaining = viewNames.filter((n) => !newRemoved.has(n));
    if (remaining.length > 0 && name === selected) {
      setSelected(remaining[0]);
    }
    onResultChange?.(buildEditedResult({ removed: newRemoved }));
  };

  // Restore a removed view
  const handleRestoreView = (name: string) => {
    const newRemoved = new Set(removedViews);
    newRemoved.delete(name);
    setRemovedViews(newRemoved);
    onResultChange?.(buildEditedResult({ removed: newRemoved }));
  };

  return {
    selected, setSelected, editingYaml, yamlErrors, removedViews, buildEditedResult,
    handleStartEdit, handleCancelEdit, handleYamlChange, handleRemoveView, handleRestoreView,
    isEditing: selected in editingYaml,
    hasEdits: Object.keys(editingYaml).length > 0 || removedViews.size > 0,
  };
};

export type ViewEdits = ReturnType<typeof useViewEdits>;

/** Saving the edited result through onSave, with success / failure feedback. */
export const useUCMVSave = (
  onSave: ((updated: UCMVResult) => Promise<void>) | undefined,
  buildEditedResult: () => UCMVResult,
) => {
  const [isSaving, setIsSaving] = useState(false);
  const [saveSuccess, setSaveSuccess] = useState(false);
  const [saveError, setSaveError] = useState<string | null>(null);

  const handleSave = useCallback(async () => {
    if (!onSave) return;
    setIsSaving(true);
    setSaveSuccess(false);
    setSaveError(null);
    try {
      await onSave(buildEditedResult());
      setSaveSuccess(true);
      setTimeout(() => setSaveSuccess(false), 3000);
    } catch (err) {
      setSaveError(err instanceof Error ? err.message : 'Save failed');
    } finally {
      setIsSaving(false);
    }
  }, [onSave, buildEditedResult]);

  return { isSaving, saveSuccess, setSaveSuccess, saveError, setSaveError, handleSave };
};

export type UCMVSaveState = ReturnType<typeof useUCMVSave>;

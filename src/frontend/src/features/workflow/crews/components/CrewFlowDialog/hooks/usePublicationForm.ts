import { useCallback, useEffect, useState } from 'react';
import { FlowService } from '../../../../../../api/workflow/FlowService';
import { PublicationService } from '../../../../../../api/workflow/PublicationService';
import { useAppStore as useChatAppStore } from '../../../../../chat/store/appStore';
import type {
  PublicationProtocol,
  PublicationResponse,
  PublishableEntity,
} from '../../../../../../types/workflow/publication';
import { PublicationInputField, buildInputSchema } from '../publicationInputFields';
import {
  DEFAULT_PROTOCOLS,
  EXTERNAL_NAME_PATTERN,
  formFromPublication,
  publishErrorMessage,
} from '../publishDialogModel';

export interface PublicationFormOptions {
  open: boolean;
  onClose: () => void;
  entityType: PublishableEntity;
  entityId: string;
  entityName: string;
  nodes?: unknown[];
  onChanged?: (published: boolean) => void;
}

type ErrorSink = (error: string | null) => void;

/**
 * Reload the chat-mode catalog after a publication changes.
 *
 * That catalog is now filtered to what is published TO CHAT, so publishing is
 * what puts something in the rail and enables the composer's "Use existing"
 * control. Without this the change is only visible after a reload — the user
 * publishes, goes to chat, and finds their crew missing.
 *
 * Same seam SaveCrew uses for the same reason (`components/Crew/SaveCrew.tsx`);
 * everything downstream is subscribed to that store, so one call updates the
 * rail and the pill together.
 */
const refreshChatCatalog = () => {
  void useChatAppStore.getState().loadCatalog();
};

/** What each crew in a flow delivers, as saved on the flow. */
async function savedFlowOutcomes(flowId: string): Promise<Record<string, string>> {
  const flow = await FlowService.getFlow(flowId);
  const config = (flow?.flowConfig ?? flow?.flow_config ?? {}) as {
    outcomes?: Record<string, string>;
  };
  return config.outcomes ?? {};
}

/** The editable fields, loaded from the saved publication each time the dialog opens. */
function usePublicationFields(options: PublicationFormOptions, setError: ErrorSink) {
  const { open, entityType, entityId, entityName, nodes } = options;
  const [loading, setLoading] = useState(false);
  const [existing, setExisting] = useState<PublicationResponse | null>(null);
  const [externalName, setExternalName] = useState('');
  const [description, setDescription] = useState('');
  // What each crew in this FLOW delivers. Kept on the flow, not on the
  // publication: a conversational flow uses it to pick which crew a follow-up
  // needs, published or not.
  const [outcomes, setOutcomes] = useState<Record<string, string>>({});
  const [protocols, setProtocols] = useState<PublicationProtocol[]>(DEFAULT_PROTOCOLS);
  // Only a crew needs the switch: a flow holds a conversation when its state
  // declares it, which the flow's own editor owns.
  const [conversational, setConversational] = useState(false);
  const [inputFields, setInputFields] = useState<PublicationInputField[]>([]);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const publication = await PublicationService.get(entityType, entityId);
      setExisting(publication);
      if (entityType === 'flow') setOutcomes(await savedFlowOutcomes(entityId));
      const seeded = formFromPublication(publication, entityType, entityName, nodes);
      setExternalName(seeded.externalName);
      setDescription(seeded.description);
      setProtocols(seeded.protocols);
      setConversational(seeded.conversational);
      setInputFields(seeded.inputFields);
    } catch (e) {
      setError(e instanceof Error ? e.message : 'Could not load publication');
    } finally {
      setLoading(false);
    }
  }, [entityType, entityId, entityName, nodes, setError]);

  useEffect(() => {
    if (open) void load();
  }, [open, load]);

  const toggleProtocol = (protocol: PublicationProtocol) => {
    setProtocols((current) =>
      current.includes(protocol) ? current.filter((p) => p !== protocol) : [...current, protocol],
    );
  };

  return {
    loading, existing, externalName, setExternalName, description, setDescription,
    outcomes, setOutcomes, protocols, toggleProtocol, conversational, setConversational,
    inputFields, setInputFields,
  };
}

type PublicationFields = ReturnType<typeof usePublicationFields>;

/** Publish and unpublish, and whether the form may be published as it stands. */
function usePublicationSave(options: PublicationFormOptions, fields: PublicationFields, setError: ErrorSink) {
  const { onClose, entityType, entityId, onChanged } = options;
  const [saving, setSaving] = useState(false);

  const finish = (published: boolean) => {
    refreshChatCatalog();
    onChanged?.(published);
    onClose();
  };

  const handlePublish = async () => {
    setSaving(true);
    setError(null);
    try {
      await PublicationService.publish(entityType, entityId, {
        external_name: fields.externalName,
        description: fields.description,
        protocols: fields.protocols,
        input_schema: buildInputSchema(fields.inputFields),
        ...(entityType === 'crew' ? { conversational: fields.conversational } : {}),
      });
      // Saved to the FLOW, not the publication: the selection that uses these
      // runs for any conversational flow, whether or not it is published.
      if (entityType === 'flow') await FlowService.updateFlowOutcomes(entityId, fields.outcomes);
      finish(true);
    } catch (e) {
      setError(publishErrorMessage(e));
    } finally {
      setSaving(false);
    }
  };

  const handleUnpublish = async () => {
    setSaving(true);
    setError(null);
    try {
      await PublicationService.unpublish(entityType, entityId);
      finish(false);
    } catch (e) {
      setError(e instanceof Error ? e.message : 'Could not unpublish');
    } finally {
      setSaving(false);
    }
  };

  const nameIsValid = EXTERNAL_NAME_PATTERN.test(fields.externalName);
  const canPublish = nameIsValid && fields.description.trim().length > 0
    && fields.protocols.length > 0 && !saving && !fields.loading;
  return { saving, nameIsValid, canPublish, handlePublish, handleUnpublish };
}

/** Everything the publish dialog reads and calls. */
export function usePublicationForm(options: PublicationFormOptions) {
  const [error, setError] = useState<string | null>(null);
  const fields = usePublicationFields(options, setError);
  const save = usePublicationSave(options, fields, setError);
  return { ...fields, ...save, error };
}

export type PublicationForm = ReturnType<typeof usePublicationForm>;

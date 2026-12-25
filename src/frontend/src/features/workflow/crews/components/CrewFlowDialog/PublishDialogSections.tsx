import React from 'react';
import {
  Box,
  Button,
  Checkbox,
  Chip,
  CircularProgress,
  DialogActions,
  DialogTitle,
  FormControlLabel,
  Stack,
  TextField,
  Typography,
} from '@mui/material';
import PublicIcon from '@mui/icons-material/Public';
import { Bot, MessageCircle, Plug } from 'lucide-react';
import type { PublishableEntity } from '../../../../../types/workflow/publication';
import type { PublicationForm } from './hooks/usePublicationForm';
import { externalNameHelp, sectionSx } from './publishDialogModel';

const destinations = [
  { id: 'chat', title: 'Workspace chat', description: 'Available in Use existing, inside this workspace.', icon: MessageCircle },
  { id: 'mcp', title: 'MCP clients', description: 'Let connected tools such as Claude Code and Cursor run it.', icon: Plug },
  { id: 'a2a', title: 'Agent platforms', description: 'Let other agents discover and run it through A2A.', icon: Bot },
] as const;

interface SectionProps {
  form: PublicationForm;
  entityType: PublishableEntity;
}

export const PublishHeader: React.FC<{ entityType: PublishableEntity; entityName: string; published: boolean }> = ({
  entityType, entityName, published,
}) => (
  <DialogTitle component="div">
    <Stack direction="row" spacing={1.5} alignItems="center">
      <Box sx={{ display: 'flex', p: 1.25, borderRadius: 3, bgcolor: 'action.hover' }}><PublicIcon fontSize="small" /></Box>
      <Box sx={{ flex: 1, minWidth: 0 }}>
        <Typography component="h2" sx={{ fontSize: 20, fontWeight: 600 }}>Publish {entityType}</Typography>
        <Typography variant="body2" color="text.secondary" sx={{ overflowWrap: 'anywhere' }}>{entityName}</Typography>
      </Box>
      <Chip size="small" variant="outlined" color={published ? 'success' : 'default'} label={published ? 'Published' : 'Not published'} />
    </Stack>
  </DialogTitle>
);

export const PublishDetailsSection: React.FC<SectionProps> = ({ form, entityType }) => {
  const { externalName, setExternalName, description, setDescription, saving, nameIsValid } = form;
  return (
    <Box component="section" aria-label="Publication details" sx={sectionSx}>
      <Typography component="h3" variant="subtitle2" sx={{ mb: 0.5 }}>Details</Typography>
      <Typography variant="body2" color="text.secondary" sx={{ mb: 2.5 }}>Help people and agents recognize when to use this {entityType}.</Typography>
      <Stack spacing={2.5}>
        <TextField label="External name" value={externalName} onChange={e => setExternalName(e.target.value)}
          fullWidth size="small" disabled={saving} error={externalName.length > 0 && !nameIsValid}
          helperText={externalNameHelp(externalName, nameIsValid, Boolean(form.existing))} />
        <TextField label="Description" value={description} onChange={e => setDescription(e.target.value)}
          fullWidth multiline minRows={3} size="small" disabled={saving}
          placeholder="What does it deliver, and when should someone use it?"
          helperText="Describe the result and include phrases someone might use to ask for it." />
      </Stack>
    </Box>
  );
};

export const PublishDestinationsSection: React.FC<SectionProps> = ({ form, entityType }) => (
  <Box component="section" aria-label="Publication availability" sx={sectionSx}>
    <Typography component="h3" variant="subtitle2" sx={{ mb: 0.5 }}>Where it is available</Typography>
    <Typography variant="body2" color="text.secondary" sx={{ mb: 2 }}>Choose one or more places that can run this {entityType}.</Typography>
    <Stack spacing={1}>
      {destinations.map(({ id, title, description: detail, icon: Icon }) => {
        const selected = form.protocols.includes(id);
        return <FormControlLabel key={id} sx={{ m: 0, p: 1.25, gap: 1, borderRadius: 2.5,
          border: 1, borderColor: selected ? 'text.secondary' : 'divider', bgcolor: selected ? 'action.hover' : 'transparent',
          alignItems: 'flex-start', '& .MuiFormControlLabel-label': { flex: 1, minWidth: 0 } }}
          control={<Checkbox size="small" color="default" checked={selected} disabled={form.saving}
            inputProps={{ 'aria-label': title }} onChange={() => form.toggleProtocol(id)} sx={{ p: 0.25, mt: 0.25 }} />}
          label={<Box sx={{ display: 'flex', gap: 1.25, alignItems: 'flex-start' }}>
            <Box sx={{ display: 'flex', mt: 0.5, color: 'text.secondary' }}><Icon size={17} /></Box>
            <Box><Typography variant="body2" sx={{ fontWeight: 600 }}>{title}</Typography>
              <Typography variant="caption" color="text.secondary" sx={{ display: 'block', mt: 0.25 }}>{detail}</Typography></Box>
          </Box>} />;
      })}
    </Stack>
    {form.protocols.length === 0 && <Typography role="status" variant="caption" color="warning.main" sx={{ display: 'block', mt: 1 }}>Select at least one destination to publish.</Typography>}
  </Box>
);

export const PublishConversationSection: React.FC<{ form: PublicationForm }> = ({ form }) => (
  <Box component="section" aria-label="Conversation behavior" sx={sectionSx}>
    <Typography component="h3" variant="subtitle2" sx={{ mb: 1 }}>Conversation</Typography>
    <FormControlLabel sx={{ m: 0, alignItems: 'flex-start' }}
      control={<Checkbox color="default" checked={form.conversational} disabled={form.saving}
        onChange={e => form.setConversational(e.target.checked)} inputProps={{ 'aria-label': 'Holds a conversation' }} sx={{ pl: 0, pt: 0.25 }} />}
      label={<Box><Typography variant="body2" sx={{ fontWeight: 500 }}>Continue this crew on follow-ups</Typography>
        <Typography variant="caption" color="text.secondary">Run it again with recent conversation context. Leave this off for a single request.</Typography></Box>} />
  </Box>
);

/** The label on the primary button. */
const publishLabel = (saving: boolean, published: boolean): string => {
  if (saving) return 'Saving…';
  return published ? 'Update publication' : 'Publish';
};

export const PublishActions: React.FC<{ form: PublicationForm; onClose: () => void }> = ({ form, onClose }) => {
  const { existing, saving, loading, canPublish, handlePublish, handleUnpublish } = form;
  return (
    <DialogActions>
      {existing && <Button color="error" onClick={handleUnpublish} disabled={saving || loading}>Unpublish</Button>}
      <Box sx={{ flex: 1 }} />
      <Button color="inherit" onClick={onClose} disabled={saving}>Cancel</Button>
      <Button variant="contained" onClick={handlePublish} disabled={!canPublish}
        startIcon={saving ? <CircularProgress size={16} color="inherit" /> : undefined}>
        {publishLabel(saving, Boolean(existing))}
      </Button>
    </DialogActions>
  );
};

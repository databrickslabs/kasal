import React from 'react';
import {
  Box,
  IconButton,
  List,
  ListItemButton,
  ListItemText,
  Paper,
  Tooltip,
  Typography,
} from '@mui/material';
import DeleteOutlineIcon from '@mui/icons-material/DeleteOutline';
import UndoIcon from '@mui/icons-material/Undo';
import type { ViewEdits } from './useUCMVEditing';

interface ViewItemProps {
  name: string;
  edits: ViewEdits;
  editable: boolean;
}

/** Remove (or restore a removed) view, without selecting it. */
const RemoveRestoreButton: React.FC<{ isRemoved: boolean; onRemove: () => void; onRestore: () => void }> = ({
  isRemoved, onRemove, onRestore,
}) => (
  <Box sx={{ ml: 0.5, flexShrink: 0 }} onClick={(e) => e.stopPropagation()}>
    {isRemoved ? (
      <Tooltip title="Restore view">
        <IconButton size="small" onClick={onRestore} sx={{ p: 0.25 }}>
          <UndoIcon sx={{ fontSize: 14 }} />
        </IconButton>
      </Tooltip>
    ) : (
      <Tooltip title="Remove view">
        <IconButton size="small" onClick={onRemove} sx={{ p: 0.25 }}>
          <DeleteOutlineIcon sx={{ fontSize: 14 }} />
        </IconButton>
      </Tooltip>
    )}
  </Box>
);

const ViewItem: React.FC<ViewItemProps> = ({ name, edits, editable }) => {
  const isRemoved = edits.removedViews.has(name);
  const isModified = name in edits.editingYaml;
  return (
    <ListItemButton
      selected={name === edits.selected}
      onClick={() => !isRemoved && edits.setSelected(name)}
      disabled={isRemoved}
      sx={{
        px: 1.5,
        py: 0.5,
        opacity: isRemoved ? 0.4 : 1,
        textDecoration: isRemoved ? 'line-through' : 'none',
      }}
    >
      <ListItemText
        primary={
          <Box display="flex" alignItems="center" gap={0.5}>
            <Typography
              variant="body2"
              fontFamily="monospace"
              fontSize="0.8rem"
              noWrap
              sx={{ flexGrow: 1 }}
            >
              {name}
            </Typography>
            {isModified && !isRemoved && (
              <Box sx={{ width: 6, height: 6, borderRadius: '50%', bgcolor: 'warning.main', flexShrink: 0 }} />
            )}
          </Box>
        }
      />
      {editable && (
        <RemoveRestoreButton
          isRemoved={isRemoved}
          onRemove={() => edits.handleRemoveView(name)}
          onRestore={() => edits.handleRestoreView(name)}
        />
      )}
    </ListItemButton>
  );
};

/** Sidebar list of the metric views, with remove / restore when editable. */
const UCMVViewSidebar: React.FC<{ viewNames: string[]; edits: ViewEdits; editable: boolean }> = ({
  viewNames, edits, editable,
}) => (
  <Paper
    variant="outlined"
    sx={{
      width: 220,
      minWidth: 220,
      overflow: 'auto',
      flexShrink: 0,
    }}
  >
    <List dense disablePadding>
      {viewNames.map((name) => <ViewItem key={name} name={name} edits={edits} editable={editable} />)}
    </List>
  </Paper>
);

export default UCMVViewSidebar;

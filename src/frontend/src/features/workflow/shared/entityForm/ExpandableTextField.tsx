/**
 * A multi-line field with an expand button, and the full-size dialog it opens.
 */
import React from 'react';
import {
  Box,
  Button,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  IconButton,
  InputAdornment,
  TextField,
} from '@mui/material';
import OpenInFullIcon from '@mui/icons-material/OpenInFull';
import CloseIcon from '@mui/icons-material/Close';

interface ExpandableTextFieldProps {
  label: string;
  value: string;
  onChange: (value: string) => void;
  rows: number;
  required?: boolean;
  onExpand: () => void;
  /** The expand button's tooltip, e.g. "Expand goal". */
  expandTitle: string;
}

export const ExpandableTextField: React.FC<ExpandableTextFieldProps> = ({
  label, value, onChange, rows, required, onExpand, expandTitle,
}) => (
  <TextField
    fullWidth
    label={label}
    value={value}
    onChange={(e) => onChange(e.target.value)}
    multiline
    rows={rows}
    required={required}
    InputProps={{
      endAdornment: (
        <InputAdornment position="end">
          <IconButton
            edge="end"
            onClick={onExpand}
            size="small"
            sx={{ opacity: 0.7 }}
            title={expandTitle}
          >
            <OpenInFullIcon fontSize="small" />
          </IconButton>
        </InputAdornment>
      )
    }}
  />
);

interface ExpandedTextDialogProps {
  open: boolean;
  title: string;
  value: string;
  onChange: (value: string) => void;
  onClose: () => void;
}

export const ExpandedTextDialog: React.FC<ExpandedTextDialogProps> = ({ open, title, value, onChange, onClose }) => (
  <Dialog
    open={open}
    onClose={onClose}
    fullWidth
    maxWidth="md"
  >
    <DialogTitle>
      <Box sx={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
        {title}
        <IconButton onClick={onClose}>
          <CloseIcon />
        </IconButton>
      </Box>
    </DialogTitle>
    <DialogContent>
      <TextField
        autoFocus
        fullWidth
        multiline
        rows={15}
        value={value}
        onChange={(e) => onChange(e.target.value)}
        variant="outlined"
        sx={{ mt: 2 }}
      />
    </DialogContent>
    <DialogActions>
      <Button onClick={onClose} variant="contained">
        Done
      </Button>
    </DialogActions>
  </Dialog>
);

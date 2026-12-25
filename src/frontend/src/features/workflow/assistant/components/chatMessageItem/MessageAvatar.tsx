import React from 'react';
import { Avatar } from '@mui/material';
import SmartToyIcon from '@mui/icons-material/SmartToy';
import PersonIcon from '@mui/icons-material/Person';
import type { ChatMessage } from '../../types/index';
import { avatarColor } from './messageAppearance';

/** The person avatar for the user; the agent avatar, coloured by type, for everything else. */
export const MessageAvatar: React.FC<{ type: ChatMessage['type'] }> = ({ type }) => (
  <Avatar sx={{ bgcolor: avatarColor(type), width: 32, height: 32 }}>
    {type === 'user' ? <PersonIcon sx={{ fontSize: 20 }} /> : <SmartToyIcon sx={{ fontSize: 20 }} />}
  </Avatar>
);

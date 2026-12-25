import React, { useState } from 'react';
import {
  Dialog,
  DialogTitle,
  DialogContent,
  DialogActions,
  Button,
  Typography,
  Alert,
  Box,
  Chip,
  List,
  ListItem,
  ListItemText,
  Divider,
  Collapse
} from '@mui/material';
import WarningIcon from '@mui/icons-material/Warning';
import SecurityIcon from '@mui/icons-material/Security';
import ExpandMoreIcon from '@mui/icons-material/ExpandMore';
import ExpandLessIcon from '@mui/icons-material/ExpandLess';
import { Tool } from '../../../types/workflow/tool';

import { TOOL_SECURITY_INFO } from './securityDisclaimerUtils';
interface SecurityDisclaimerProps {
  open: boolean;
  onClose: () => void;
  onConfirm: () => void;
  tool: Tool | null;
}

const SecurityDisclaimer: React.FC<SecurityDisclaimerProps> = ({
  open,
  onClose,
  onConfirm,
  tool
}) => {
  const [showDetails, setShowDetails] = useState(false);
  
  if (!tool) return null;

  const securityInfo = TOOL_SECURITY_INFO[tool.title] || {
    riskLevel: 'MEDIUM' as const,
    description: 'This tool may pose security risks in multi-tenant environments',
    risks: ['Potential for unauthorized access', 'May affect other users'],
    mitigations: ['Monitor usage carefully', 'Implement proper access controls'],
    singleTenantRiskLevel: 'LOW' as const,
    singleTenantRisks: ['Limited risk in containerized single-tenant environment'],
    singleTenantMitigations: ['Container isolation provides security boundaries'],
    deploymentContext: 'Single-tenant containerized deployment'
  };

  const getRiskColor = (level: string) => {
    switch (level) {
      case 'CRITICAL': return 'error';
      case 'HIGH': return 'warning';
      case 'MEDIUM': return 'info';
      case 'LOW': return 'success';
      default: return 'default';
    }
  };

  return (
    <Dialog 
      open={open} 
      onClose={onClose}
      maxWidth="md"
      fullWidth
      PaperProps={{
        sx: { minHeight: '400px' }
      }}
    >
      <DialogTitle sx={{ display: 'flex', alignItems: 'center', gap: 1, pb: 1 }}>
        <SecurityIcon color="error" />
        <Typography variant="h6">Security Warning</Typography>
        <Box sx={{ ml: 'auto', display: 'flex', gap: 1 }}>
          <Chip 
            label={`MULTI-TENANT: ${securityInfo.riskLevel}`}
            color={getRiskColor(securityInfo.riskLevel)}
            size="small"
          />
          {securityInfo.singleTenantRiskLevel && (
            <Chip 
              label={`SINGLE-TENANT: ${securityInfo.singleTenantRiskLevel}`}
              color={getRiskColor(securityInfo.singleTenantRiskLevel)}
              size="small"
              variant="outlined"
            />
          )}
        </Box>
      </DialogTitle>
      
      <DialogContent>
        <Alert severity="warning" sx={{ mb: 3 }}>
          <Typography variant="subtitle1" gutterBottom>
            <strong>⚠️ You are about to enable: {tool.title}</strong>
          </Typography>
          <Typography variant="body2" sx={{ mb: 2 }}>
            This tool has security implications. Please review the risk classifications below.
          </Typography>
          
          <Box sx={{ display: 'flex', alignItems: 'center', gap: 1, mb: 2 }}>
            <Typography variant="body2" sx={{ fontWeight: 'bold' }}>
              Security Risk Levels:
            </Typography>
            <Chip 
              label={`Multi-Tenant: ${securityInfo.riskLevel}`}
              color={getRiskColor(securityInfo.riskLevel)}
              size="small"
            />
            <Chip 
              label={`Single-Tenant: ${securityInfo.singleTenantRiskLevel || 'LOW'}`}
              color={getRiskColor(securityInfo.singleTenantRiskLevel || 'LOW')}
              size="small"
              variant="outlined"
            />
          </Box>

          <Button
            onClick={() => setShowDetails(!showDetails)}
            startIcon={showDetails ? <ExpandLessIcon /> : <ExpandMoreIcon />}
            size="small"
            sx={{ mt: 1 }}
          >
            {showDetails ? 'Hide Details' : 'Show Security Details'}
          </Button>
        </Alert>

        <Collapse in={showDetails}>
          <Box sx={{ mb: 3 }}>
            {securityInfo.deploymentContext && (
              <Typography variant="body2" sx={{ mb: 2, fontStyle: 'italic', color: 'text.secondary' }}>
                Deployment Context: {securityInfo.deploymentContext}
              </Typography>
            )}

            {/* Multi-tenant risks */}
            <Box sx={{ mb: 3 }}>
              <Typography variant="h6" color="error" gutterBottom sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
                <WarningIcon /> Multi-Tenant Security Risks
              </Typography>
              <List dense>
                {securityInfo.risks.map((risk, index) => (
                  <ListItem key={index} sx={{ py: 0.5 }}>
                    <ListItemText 
                      primary={`• ${risk}`}
                      sx={{ color: 'error.main' }}
                    />
                  </ListItem>
                ))}
              </List>
            </Box>

            {/* Single-tenant risks */}
            {securityInfo.singleTenantRisks && (
              <Box sx={{ mb: 3 }}>
                <Typography variant="h6" color="info.main" gutterBottom sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
                  📦 Single-Tenant Containerized Risks
                </Typography>
                <List dense>
                  {securityInfo.singleTenantRisks.map((risk, index) => (
                    <ListItem key={index} sx={{ py: 0.5 }}>
                      <ListItemText 
                        primary={`• ${risk}`}
                        sx={{ color: 'info.main' }}
                      />
                    </ListItem>
                  ))}
                </List>
              </Box>
            )}

            <Divider sx={{ my: 2 }} />

            {/* Multi-tenant mitigations */}
            <Box sx={{ mb: 2 }}>
              <Typography variant="h6" color="success.main" gutterBottom>
                🛡️ General Security Mitigations
              </Typography>
              <List dense>
                {securityInfo.mitigations.map((mitigation, index) => (
                  <ListItem key={index} sx={{ py: 0.5 }}>
                    <ListItemText 
                      primary={`• ${mitigation}`}
                      sx={{ color: 'text.secondary' }}
                    />
                  </ListItem>
                ))}
              </List>
            </Box>

            {/* Single-tenant mitigations */}
            {securityInfo.singleTenantMitigations && (
              <Box sx={{ mb: 2 }}>
                <Typography variant="h6" color="success.main" gutterBottom>
                  ✅ Container Security Mitigations
                </Typography>
                <List dense>
                  {securityInfo.singleTenantMitigations.map((mitigation, index) => (
                    <ListItem key={index} sx={{ py: 0.5 }}>
                      <ListItemText 
                        primary={`• ${mitigation}`}
                        sx={{ color: 'success.main' }}
                      />
                    </ListItem>
                  ))}
                </List>
              </Box>
            )}
          </Box>
        </Collapse>

        <Alert severity="error" sx={{ mt: 3 }}>
          <Typography variant="body2">
            <strong>By enabling this tool, you acknowledge that:</strong>
          </Typography>
          <Typography variant="body2" component="ul" sx={{ mt: 1, mb: 0 }}>
            <li>You understand the security risks associated with this tool</li>
            <li>You will monitor its usage in your environment</li>
            <li>You are responsible for implementing appropriate security controls</li>
            <li>This tool may access sensitive data or system resources</li>
          </Typography>
        </Alert>
      </DialogContent>

      <DialogActions sx={{ px: 3, pb: 3 }}>
        <Button onClick={onClose} variant="outlined">
          Cancel
        </Button>
        <Button 
          onClick={onConfirm} 
          variant="contained" 
          color="warning"
          startIcon={<SecurityIcon />}
        >
          I Understand the Risks - Enable Tool
        </Button>
      </DialogActions>
    </Dialog>
  );
};

export default SecurityDisclaimer;
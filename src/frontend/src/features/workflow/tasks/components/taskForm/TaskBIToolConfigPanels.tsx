/**
 * Config panels for the Power BI, metric view and Genie generator tools, each
 * shown only while its tool is selected.
 */
import React from 'react';
import { Box, Typography } from '@mui/material';
import type { Agent } from '../../../../../types/workflow/agent';
import { MeasureConverterConfigSelector, type MeasureConverterConfig } from '../../../../tools/components/configuration/MeasureConverterConfigSelector';
import { PowerBIHierarchiesConfigSelector, type PowerBIHierarchiesConfig } from '../../../../tools/components/configuration/PowerBIHierarchiesConfigSelector';
import { PowerBIFieldParametersConfigSelector, type PowerBIFieldParametersConfig } from '../../../../tools/components/configuration/PowerBIFieldParametersConfigSelector';
import { PowerBIReportReferencesConfigSelector, type PowerBIReportReferencesConfig } from '../../../../tools/components/configuration/PowerBIReportReferencesConfigSelector';
import { PowerBIDaxExecutorConfigSelector, type PowerBIDaxExecutorConfig } from '../../../../tools/components/configuration/PowerBIDaxExecutorConfigSelector';
import { UCMetricViewGeneratorConfigSelector, type UCMetricViewGeneratorConfig } from '../../../../tools/components/configuration/UCMetricViewGeneratorConfigSelector';
import { GenieSpaceConfigSelector, type GenieSpaceConfig } from '../../../../tools/components/configuration/GenieSpaceConfigSelector';
import { MetricViewDeployerConfigSelector, type MetricViewDeployerConfig } from '../../../../tools/components/configuration/MetricViewDeployerConfigSelector';
import { UCMVGenieConfigGeneratorConfigSelector, type UCMVGenieConfigGeneratorConfig } from '../../../../tools/components/configuration/UCMVGenieConfigGeneratorConfigSelector';
import { PBIVisualUCMVMapperConfigSelector, type PBIVisualUCMVMapperConfig } from '../../../../tools/components/configuration/PBIVisualUCMVMapperConfigSelector';
import { DatabricksDashboardCreatorConfigSelector, type DatabricksDashboardCreatorConfig } from '../../../../tools/components/configuration/DatabricksDashboardCreatorConfigSelector';
import { BIExtractionToolConfigSections } from '../BIExtractionToolConfigSections';
import type { TaskToolState } from './hooks/useTaskToolState';
import type { MirroredConfigKey } from './taskFormModel';

// Panel tints, as the r, g, b of their background and border.
const PURPLE = '156, 39, 176';
const TEAL = '0, 150, 136';
const BLUE = '25, 118, 210';
const LIGHT_BLUE = '33, 150, 243';
const ORANGE = '255, 152, 0';

type OnConfigChange = (config: unknown) => void;

interface PanelSpec {
  key: string;
  title: string;
  tint: string;
  /** The config also lives in a state of its own (see MIRRORED_CONFIG_KEYS). */
  mirrored?: boolean;
  render: (value: unknown, onChange: OnConfigChange, agent?: Agent) => React.ReactNode;
}

const panel = (key: string, tint: string, render: PanelSpec['render']): PanelSpec =>
  ({ key, title: `${key} Configuration`, tint, render });

const mirroredPanel = (key: MirroredConfigKey, toolNumber: number, tint: string, render: PanelSpec['render']): PanelSpec =>
  ({ key, title: `${key} (Tool ${toolNumber}) Configuration`, tint, mirrored: true, render });

const PANELS_BEFORE_EXTRACTION: PanelSpec[] = [
  panel('Measure Conversion Pipeline', PURPLE, (value, onChange) => (
    <MeasureConverterConfigSelector value={value as MeasureConverterConfig} onChange={onChange} />
  )),
  panel('Power BI Hierarchies Tool', PURPLE, (value, onChange) => (
    <PowerBIHierarchiesConfigSelector value={value as PowerBIHierarchiesConfig} onChange={onChange} />
  )),
  panel('Power BI Field Parameters & Calculation Groups Tool', TEAL, (value, onChange) => (
    <PowerBIFieldParametersConfigSelector value={value as PowerBIFieldParametersConfig} onChange={onChange} />
  )),
  panel('Power BI Report References Tool', PURPLE, (value, onChange) => (
    <PowerBIReportReferencesConfigSelector value={value as PowerBIReportReferencesConfig} onChange={onChange} />
  )),
  panel('Power BI DAX Executor', BLUE, (value, onChange) => (
    <PowerBIDaxExecutorConfigSelector value={value as PowerBIDaxExecutorConfig} onChange={onChange} />
  )),
  panel('UC Metric View Generator', PURPLE, (value, onChange, agent) => (
    <UCMetricViewGeneratorConfigSelector
      agentId={agent?.id}
      agentSkills={agent ? agent.skills ?? [] : undefined}
      agentName={agent?.name}
      value={value as UCMetricViewGeneratorConfig}
      onChange={onChange}
    />
  )),
  mirroredPanel('Metric View Deployer', 88, LIGHT_BLUE, (value, onChange) => (
    <MetricViewDeployerConfigSelector value={value as MetricViewDeployerConfig} onChange={onChange} />
  )),
  mirroredPanel('UCMV Genie Space Config Generator', 93, PURPLE, (value, onChange) => (
    <UCMVGenieConfigGeneratorConfigSelector value={value as UCMVGenieConfigGeneratorConfig} onChange={onChange} />
  )),
  mirroredPanel('PBI Visual-UCMV Mapper', 94, ORANGE, (value, onChange) => (
    <PBIVisualUCMVMapperConfigSelector value={value as PBIVisualUCMVMapperConfig} onChange={onChange} />
  )),
  mirroredPanel('Databricks Dashboard Creator', 95, LIGHT_BLUE, (value, onChange) => (
    <DatabricksDashboardCreatorConfigSelector value={value as DatabricksDashboardCreatorConfig} onChange={onChange} />
  )),
];

const PANELS_AFTER_EXTRACTION: PanelSpec[] = [
  mirroredPanel('Genie Space Generator', 92, TEAL, (value, onChange) => (
    <GenieSpaceConfigSelector value={value as GenieSpaceConfig} onChange={onChange} />
  )),
];

const ToolConfigPanel: React.FC<{ title: string; tint: string; children: React.ReactNode }> = ({ title, tint, children }) => (
  <Box sx={{ mt: 2 }}>
    <Typography variant="subtitle2" sx={{ mb: 1, fontWeight: 600 }}>
      {title}
    </Typography>
    <Box sx={{
      p: 2,
      backgroundColor: `rgba(${tint}, 0.04)`,
      borderRadius: 1,
      border: `1px solid rgba(${tint}, 0.2)`
    }}>
      {children}
    </Box>
  </Box>
);

interface PanelsProps {
  toolState: TaskToolState;
  agent?: Agent;
}

const Panels: React.FC<PanelsProps & { specs: PanelSpec[] }> = ({ specs, toolState, agent }) => (
  <>
    {specs.filter(spec => toolState.isToolSelected(spec.key)).map(spec => {
      const key = spec.key as MirroredConfigKey;
      const value = spec.mirrored ? toolState.mirroredValue(key) : (toolState.toolConfigs[spec.key] || {});
      const onChange: OnConfigChange = spec.mirrored
        ? (config) => toolState.changeMirroredConfig(key, config)
        : (config) => toolState.setToolConfig(spec.key, config);
      return (
        <ToolConfigPanel key={spec.key} title={spec.title} tint={spec.tint}>
          {spec.render(value, onChange, agent)}
        </ToolConfigPanel>
      );
    })}
  </>
);

export const TaskBIToolConfigPanels: React.FC<PanelsProps> = ({ toolState, agent }) => (
  <>
    <Panels specs={PANELS_BEFORE_EXTRACTION} toolState={toolState} agent={agent} />

    {/* Pipeline Config Generator (90) + UCMV Drift Monitor (98) */}
    <BIExtractionToolConfigSections
      isToolSelected={toolState.isToolSelected}
      toolConfigs={toolState.toolConfigs}
      setToolConfig={toolState.setToolConfig}
    />

    <Panels specs={PANELS_AFTER_EXTRACTION} toolState={toolState} agent={agent} />
  </>
);

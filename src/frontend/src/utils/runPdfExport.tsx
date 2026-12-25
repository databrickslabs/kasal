import React from 'react';
import { pdf } from '@react-pdf/renderer';
import type { Run } from '../api/execution/ExecutionHistoryService';
import { PDFDocument } from './pdfGenerator';

export const generateRunPDF = async (run: Run): Promise<void> => {
  try {
    const blob = await pdf(<PDFDocument run={run} />).toBlob();
    const url = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = url;
    const sanitizedName = run.run_name.replace(/[^a-z0-9]/gi, '_').toLowerCase();
    const timestamp = new Date().toISOString().split('T')[0];
    link.download = `${sanitizedName}_${timestamp}_${run.job_id}.pdf`;
    document.body.appendChild(link);
    link.click();
    document.body.removeChild(link);
    URL.revokeObjectURL(url);
  } catch (error) {
    console.error('Error generating PDF:', error);
    throw error;
  }
};
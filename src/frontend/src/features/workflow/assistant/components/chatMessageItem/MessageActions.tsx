import React from 'react';
import type { ChatMessage } from '../../types/index';
import BuilderRunActions from '../BuilderRunActions';
import BuilderCatalogAction from '../BuilderCatalogAction';
import {
  catalogSavesFlow,
  catalogSuggestedName,
  offersCatalogAction,
  offersRunActions,
} from './messageAppearance';

/** The actions under a message: save a generated plan to the catalog, and a finished run's actions. */
export const MessageActions: React.FC<{ message: ChatMessage; showCatalogAction: boolean }> = ({
  message,
  showCatalogAction,
}) => (
  <>
    {showCatalogAction && offersCatalogAction(message) && (
      <BuilderCatalogAction flow={catalogSavesFlow(message)} suggestedName={catalogSuggestedName(message)} />
    )}
    {offersRunActions(message) && message.jobId && <BuilderRunActions key={message.jobId} jobId={message.jobId} />}
  </>
);

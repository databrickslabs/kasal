import { Models, ModelConfig } from '../../types/config/models';
import { apiClient } from '../../shared/api/client';
import { isAxiosError, type AxiosResponse } from 'axios';
import { models as defaultModels } from '../../config/models/models';
import { logger } from '../../utils/logger';
import { readShared } from '../../shared/api/sharedReads';
import {
  ApiModelListResponse,
  ApiModelResponse,
  convertApiResponseToModels,
  enabledOnly,
  extractModelsFromResponse,
  modelWriteBody,
} from './modelResponse';

interface CacheEntry<T> {
  data: T;
  timestamp: number;
  expiry: number;
}

/** Log the status and body of a rejected request, when it has a response. */
function logErrorResponse(error: unknown): void {
  if (isAxiosError(error) && error.response) {
    console.error('Error response data:', error.response.data);
    console.error('Error response status:', error.response.status);
  }
}

/** The deleteModel failure log: what came back, or why nothing did. */
function logDeleteFailure(error: unknown): void {
  if (!isAxiosError(error)) return;
  if (error.response) {
    console.error('[ModelService.deleteModel] API Error Response:', {
      status: error.response.status,
      statusText: error.response.statusText,
      data: error.response.data,
      headers: error.response.headers
    });
  } else if (error.request) {
    // The request was made but no response was received
    console.error('[ModelService.deleteModel] No response received:', error.request);
  } else {
    // Something happened in setting up the request
    console.error('[ModelService.deleteModel] Request setup error:', error.message);
  }
  console.error('[ModelService.deleteModel] Config used for request:', error.config);
}

const hasAny = (models: Models): boolean => Object.keys(models).length > 0;

export class ModelService {
  private static instance: ModelService;
  private readonly CACHE_TTL = 30 * 60 * 1000; // 30 minutes in milliseconds

  // Cache for models
  private modelsCache: CacheEntry<Models> | null = null;
  private enabledModelsCache: CacheEntry<Models> | null = null;
  private hasInitialized = false;

  // Default fallback model for complete API failures - EMPTY TO PREVENT FALLBACKS
  private readonly DEFAULT_FALLBACK_MODEL: Models = {};

  // Private constructor for singleton pattern
  private constructor() {
    // Force cache clear on initialization
    this.clearCaches();
  }

  public static getInstance(): ModelService {
    if (!ModelService.instance) {
      ModelService.instance = new ModelService();
    }
    return ModelService.instance;
  }

  /**
   * Check if cache is valid
   */
  private isCacheValid<T>(cache: CacheEntry<T> | null): cache is CacheEntry<T> {
    if (!cache) return false;
    return Date.now() < cache.expiry;
  }

  /**
   * A cache entry for data, expiring after the TTL
   */
  private setCache<T>(data: T): CacheEntry<T> {
    const now = Date.now();
    return {
      data,
      timestamp: now,
      expiry: now + this.CACHE_TTL
    };
  }

  private cacheModels(models: Models): Models {
    this.modelsCache = this.setCache(models);
    return models;
  }

  private cacheEnabled(models: Models): Models {
    this.enabledModelsCache = this.setCache(models);
    return models;
  }

  /**
   * Clear all caches
   */
  public clearCaches(): void {
    this.modelsCache = null;
    this.enabledModelsCache = null;
  }

  /** The models in a response, or the fallback when it has none. */
  private toModels(response: AxiosResponse): Models {
    return convertApiResponseToModels(extractModelsFromResponse(response), this.DEFAULT_FALLBACK_MODEL);
  }

  /**
   * Initialize the database with default models if it's empty
   * This ensures we always have models to work with
   */
  private async initializeModelsIfNeeded(): Promise<void> {
    if (this.hasInitialized) {
      return;
    }

    try {
      // Check if any models exist in the database
      const response = await apiClient.get<ApiModelListResponse>('/models');
      if (extractModelsFromResponse(response).length === 0) {
        // Create default models in the database
        await Promise.all(Object.entries(defaultModels).map(([key, model]) =>
          apiClient.post<ApiModelResponse>('/models', modelWriteBody(key, model, true))
        ));
      }
    } catch (error) {
      console.error('Error initializing models:', error);
    } finally {
      this.hasInitialized = true;
    }
  }

  /**
   * Get all models with their enabled status
   */
  public async getModels(forceRefresh = false): Promise<Models> {
    // First, ensure models are initialized
    await this.initializeModelsIfNeeded();

    // Check cache first, but allow force refresh with forceRefresh parameter
    if (!forceRefresh && this.isCacheValid(this.modelsCache)) {
      return this.modelsCache.data;
    }

    try {
      const response = await apiClient.get<ApiModelListResponse>('/models');
      const modelsData = extractModelsFromResponse(response);

      if (modelsData.length === 0) {
        console.warn('No models data found in API response, using fallback model');
        // Try loading from default static models as a fallback
        return this.cacheModels(defaultModels);
      }
      return this.cacheModels(convertApiResponseToModels(modelsData, this.DEFAULT_FALLBACK_MODEL));
    } catch (error: unknown) {
      console.error('Error fetching models from API:', error);
      logErrorResponse(error);
      // Return fallback model when API fails
      return this.cacheModels(this.DEFAULT_FALLBACK_MODEL);
    }
  }

  /**
   * Save models configuration
   */
  public async saveModels(models: Models): Promise<Models> {
    try {
      // Update models in bulk by making individual API calls
      const updatePromises = Object.entries(models).map(([key, model]) => {
        const body = modelWriteBody(key, model, model.enabled);
        return apiClient.put<ApiModelResponse>(`/models/${key}`, body).catch(error => {
          // If model doesn't exist, create it
          if (error.response && error.response.status === 404) {
            return apiClient.post<ApiModelResponse>('/models', body);
          }
          throw error;
        });
      });

      await Promise.all(updatePromises);

      // Clear caches to force refresh
      this.clearCaches();

      // Get updated models
      return this.getModels(true);
    } catch (error) {
      console.error('Error saving models to API:', error);
      throw error;
    }
  }

  /**
   * Enable or disable a specific model
   */
  public async enableModel(modelKey: string, enabled: boolean): Promise<Models> {
    try {
      // Send request according to backend format
      await apiClient.patch<ApiModelResponse>(`/models/${modelKey}/toggle`, {
        enabled: enabled
      });

      // Clear caches to force refresh
      this.clearCaches();

      // Get updated models
      return this.getModels(true);
    } catch (error: unknown) {
      console.error(`Error ${enabled ? 'enabling' : 'disabling'} model ${modelKey}:`, error);
      logErrorResponse(error);
      throw error;
    }
  }

  /** POST one of the bulk toggle endpoints and cache the models it returns. */
  private async toggleAll(path: string, action: string): Promise<Models> {
    try {
      const response = await apiClient.post<ApiModelListResponse>(path);
      const models = this.toModels(response);
      // Clear caches to force refresh, then cache what the server returned
      this.clearCaches();
      return this.cacheModels(models);
    } catch (error: unknown) {
      console.error(`Error ${action} all models:`, error);
      throw error;
    }
  }

  /**
   * Enable all models at once using the dedicated API endpoint
   */
  public async enableAllModels(): Promise<Models> {
    return this.toggleAll('/models/enable-all', 'enabling');
  }

  /**
   * Disable all models at once using the dedicated API endpoint
   */
  public async disableAllModels(): Promise<Models> {
    return this.toggleAll('/models/disable-all', 'disabling');
  }

  /**
   * Get global (system-wide) models only
   */
  public async getGlobalModels(): Promise<Models> {
    try {
      const response = await apiClient.get<ApiModelListResponse>('/models/global');
      return this.toModels(response);
    } catch (error: unknown) {
      console.error('Error fetching global models:', error);
      return this.DEFAULT_FALLBACK_MODEL;
    }
  }

  /**
   * Toggle a global (system-wide) model
   */
  public async enableGlobalModel(modelKey: string, enabled: boolean): Promise<Models> {
    try {
      await apiClient.patch<ApiModelResponse>(`/models/global/${modelKey}/toggle`, { enabled });
      // Clear caches and return refreshed global models
      this.clearCaches();
      return this.getGlobalModels();
    } catch (error: unknown) {
      console.error(`Error toggling global model ${modelKey}:`, error);
      throw error;
    }
  }


  /**
   * Get only enabled models
   */
  public async getEnabledModels(): Promise<Models> {
    // Check cache first
    if (this.isCacheValid(this.enabledModelsCache)) {
      return this.enabledModelsCache.data;
    }

    try {
      // First, ensure models are initialized
      await this.initializeModelsIfNeeded();

      const data = await readShared<ApiModelListResponse>('/models/enabled', () => apiClient.get('/models/enabled'));
      const modelsData = extractModelsFromResponse({ data } as AxiosResponse);

      if (modelsData.length === 0) {
        console.warn('No enabled models found in API response, falling back to filtration');
        // Filter the enabled models from all models, or use the fallback
        const enabledModels = enabledOnly(await this.getModels(true));
        return this.cacheEnabled(hasAny(enabledModels) ? enabledModels : this.DEFAULT_FALLBACK_MODEL);
      }
      return this.cacheEnabled(convertApiResponseToModels(modelsData, this.DEFAULT_FALLBACK_MODEL));
    } catch (error: unknown) {
      console.error('Error fetching enabled models from API:', error);
      return this.enabledAfterFailure();
    }
  }

  /**
   * The enabled models when /models/enabled failed: filtered from all models,
   * or else the static defaults.
   */
  private async enabledAfterFailure(): Promise<Models> {
    try {
      const enabledModels = enabledOnly(await this.getModels(true));
      if (hasAny(enabledModels)) {
        return this.cacheEnabled(enabledModels);
      }
    } catch (innerError: unknown) {
      console.error('Error filtering enabled models:', innerError);
    }
    // If all else fails, use our static fallback models
    return this.cacheEnabled(enabledOnly(defaultModels));
  }

  /**
   * Get active models for use in the application
   * This is an alias for getEnabledModels() for backward compatibility
   */
  public async getActiveModels(): Promise<Models> {
    return this.getEnabledModels();
  }

  /**
   * Get active models synchronously - use this when you must have a synchronous result
   * This will use cached enabled models if available, otherwise fallback to the default models
   */
  public getActiveModelsSync(): Models {
    if (this.isCacheValid(this.enabledModelsCache)) {
      return this.enabledModelsCache.data;
    }
    if (this.isCacheValid(this.modelsCache)) {
      const enabledModels = enabledOnly(this.modelsCache.data);
      // If we have any enabled models, return them
      if (hasAny(enabledModels)) {
        return enabledModels;
      }
    }
    // No valid cache, use default models
    return enabledOnly(defaultModels);
  }

  /**
   * Create a new model configuration directly using POST
   */
  public async createModel(key: string, model: ModelConfig): Promise<Models> {
    try {
      // Create the model using a direct POST request
      await apiClient.post<ApiModelResponse>('/models', modelWriteBody(key, model, model.enabled !== false));

      // Clear caches to force refresh
      this.clearCaches();

      // Get updated models
      return this.getModels(true);
    } catch (error: unknown) {
      console.error('Error creating model:', error);
      throw error;
    }
  }

  /**
   * Delete a specific model by key
   */
  public async deleteModel(modelKey: string): Promise<Models> {
    logger.debug(`[ModelService.deleteModel] START - Deleting model with key: ${modelKey}`);

    try {
      // Make sure we have the model before trying to delete it
      const existingModels = await this.getModels(true);
      if (!existingModels[modelKey]) {
        console.warn(`[ModelService.deleteModel] Model ${modelKey} doesn't exist or already deleted`);
        return existingModels; // Return current models if model doesn't exist
      }

      logger.debug(`[ModelService.deleteModel] Sending DELETE request to: /models/${modelKey}`);
      const response = await apiClient.delete(`/models/${modelKey}`);
      logger.debug(`[ModelService.deleteModel] DELETE response:`, {
        status: response.status,
        statusText: response.statusText,
        headers: response.headers,
        data: response.data
      });

      // Clear caches to force refresh
      this.clearCaches();

      if (response.status === 204 || response.status === 200) {
        return this.removeOptimistically(existingModels, modelKey);
      }
      // If status is unexpected, re-read the list
      return this.refetchAfterDelete(modelKey, response.status);
    } catch (error: unknown) {
      console.error(`[ModelService.deleteModel] ERROR - Failed to delete model ${modelKey}:`, error);
      logDeleteFailure(error);
      throw error;
    }
  }

  /**
   * The models without the deleted one, cached. The backend said it is gone,
   * so drop it locally even if a stale read would still list it.
   */
  private removeOptimistically(existingModels: Models, modelKey: string): Models {
    logger.debug(`[ModelService.deleteModel] Using optimistic update to remove model ${modelKey}`);
    const optimisticModels = { ...existingModels };
    delete optimisticModels[modelKey];
    logger.debug(`[ModelService.deleteModel] END - Deletion complete for ${modelKey}`);
    return this.cacheModels(optimisticModels);
  }

  private async refetchAfterDelete(modelKey: string, status: number): Promise<Models> {
    logger.debug(`[ModelService.deleteModel] Unexpected status ${status}, fetching updated models list`);
    const updatedModels = await this.getModels(true);
    if (updatedModels[modelKey]) {
      console.warn(`[ModelService.deleteModel] WARNING: Model ${modelKey} still exists after deletion!`, updatedModels[modelKey]);
    }
    logger.debug(`[ModelService.deleteModel] END - Deletion complete for ${modelKey}`);
    return updatedModels;
  }
}

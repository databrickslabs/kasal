import { useState } from 'react';

/** The success snackbar's message and visibility. */
export const useSuccessNotice = () => {
  const [showSuccess, setShowSuccess] = useState<boolean>(false);
  const [successMessage, setSuccessMessage] = useState<string>('');
  return { showSuccess, setShowSuccess, successMessage, setSuccessMessage };
};

export type SuccessNotice = ReturnType<typeof useSuccessNotice>;

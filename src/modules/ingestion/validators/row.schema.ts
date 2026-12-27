import { z } from 'zod';

export const RecordRowSchema = z.object({
  external_id: z.string().trim().max(100).optional().or(z.literal('')),
  full_name: z.string().trim().min(2, 'full_name is required'),
  email: z.string().trim().toLowerCase().email('invalid email format'),
  amount: z.coerce.number().finite().nonnegative('amount must be >= 0'),
  transaction_date: z
    .string()
    .trim()
    .regex(/^\d{4}-\d{2}-\d{2}$/, 'date must be YYYY-MM-DD'),
});

export type ValidatedRecordRow = z.infer<typeof RecordRowSchema>;

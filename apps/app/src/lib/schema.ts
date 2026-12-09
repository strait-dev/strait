import * as z from "zod";

export const RequestOrganizationDeletionSchema = z.object({
  organizationId: z.string({ message: "Invalid organization ID" }),
  checkCooldownOnly: z.boolean().optional(),
});

export const VerifyOrganizationDeletionSchema = z.object({
  organizationId: z.string({ message: "Invalid organization ID" }),
  verificationCode: z.string({ message: "Invalid verification code" }),
  operation: z.literal("delete").default("delete"),
});

export const VerifyOrganizationDeletionResponseSchema = z.object({
  success: z.boolean(),
  message: z.string().optional(),
  verificationToken: z.string().optional(),
});

export const DeleteOrganizationWithTokenSchema = z.object({
  organizationId: z.string({ message: "Invalid organization ID" }),
  verificationToken: z.string({ message: "Invalid verification token" }),
  nextOrganizationId: z.string({
    message: "Invalid next organization ID",
  }),
});

export const ResendOrganizationDeletionCodeSchema = z.object({
  organizationId: z.string({ message: "Invalid organization ID" }),
});

export const ResendOrganizationDeletionCodeResponseSchema = z.object({
  success: z.boolean(),
  message: z.string().optional(),
  cooldownRemaining: z.number().optional(),
});

export const DeleteLastOrganizationWithTokenSchema = z.object({
  organizationId: z.string({ message: "Invalid organization ID" }),
  verificationToken: z.string({ message: "Invalid verification token" }),
});

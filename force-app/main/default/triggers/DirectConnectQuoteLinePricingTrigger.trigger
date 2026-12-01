trigger DirectConnectQuoteLinePricingTrigger on QuoteLineItem
    (before insert, before update) {
    if (TriggerStopper.stopQuoteLine) return;
    DirectConnectQuoteLinePricingService.applyPricing(Trigger.new);
}
public without sharing class DirectConnectQuoteLinePricingService {
    private static final String DIRECT_CONNECT_LEVEL = 'Direct Connect';

    public static void applyPricing(List<QuoteLineItem> quoteLines) {
        Set<Id> pricebookEntryIds = new Set<Id>();
        for (QuoteLineItem quoteLine : quoteLines) {
            if (quoteLine.PricebookEntryId != null
                && quoteLine.Top_Line_Sales_Price__c != null) {
                pricebookEntryIds.add(quoteLine.PricebookEntryId);
            }
        }
        if (pricebookEntryIds.isEmpty()) {
            return;
        }

        Map<Id, PricebookEntry> entriesById = new Map<Id, PricebookEntry>([
            SELECT Id,
                   Product2.Level_4__c,
                   Product2.DLRS_Current_Revenue_Share_Percentage__c
            FROM PricebookEntry
            WHERE Id IN :pricebookEntryIds
        ]);

        for (QuoteLineItem quoteLine : quoteLines) {
            PricebookEntry entry = entriesById.get(quoteLine.PricebookEntryId);
            if (entry == null
                || entry.Product2.Level_4__c != DIRECT_CONNECT_LEVEL
                || quoteLine.Top_Line_Sales_Price__c == null) {
                continue;
            }

            Decimal revenueShare =
                entry.Product2.DLRS_Current_Revenue_Share_Percentage__c;
            if (revenueShare == null) {
                quoteLine.Top_Line_Sales_Price__c.addError(
                    'The Direct Connect Product is missing '
                    + 'Product2.DLRS_Current_Revenue_Share_Percentage__c.'
                );
                continue;
            }

            quoteLine.UnitPrice = (
                quoteLine.Top_Line_Sales_Price__c * revenueShare / 100
            ).setScale(2, RoundingMode.HALF_UP);
        }
    }


    public static void applyMediaType(List<AdQuoteLine> adQuoteLines) {
        Set<Id> productIds = new Set<Id>();
        Set<Id> quoteLineItemIds = new Set<Id>();
        for (AdQuoteLine adQuoteLine : adQuoteLines) {
            if (adQuoteLine.Product2Id != null) {
                productIds.add(adQuoteLine.Product2Id);
            }
            if (adQuoteLine.QuoteLineItemId != null) {
                quoteLineItemIds.add(adQuoteLine.QuoteLineItemId);
            }
        }
        if (productIds.isEmpty() && quoteLineItemIds.isEmpty()) {
            return;
        }

        Map<Id, QuoteLineItem> quoteLinesById = new Map<Id, QuoteLineItem>();
        if (!quoteLineItemIds.isEmpty()) {
            quoteLinesById = new Map<Id, QuoteLineItem>([
                SELECT Id, Product2Id
                FROM QuoteLineItem
                WHERE Id IN :quoteLineItemIds
            ]);
            for (QuoteLineItem quoteLine : quoteLinesById.values()) {
                if (quoteLine.Product2Id != null) {
                    productIds.add(quoteLine.Product2Id);
                }
            }
        }

        Map<Id, Product2> productsById = new Map<Id, Product2>([
            SELECT Id, Level_4__c
            FROM Product2
            WHERE Id IN :productIds
        ]);
        for (AdQuoteLine adQuoteLine : adQuoteLines) {
            Id productId = adQuoteLine.Product2Id;
            if (productId == null
                && quoteLinesById.containsKey(adQuoteLine.QuoteLineItemId)) {
                productId = quoteLinesById.get(adQuoteLine.QuoteLineItemId)
                    .Product2Id;
            }
            Product2 product = productsById.get(productId);
            if (product != null
                && product.Level_4__c == DIRECT_CONNECT_LEVEL) {
                adQuoteLine.MediaType = 'KPM';
            }
        }
    }
}
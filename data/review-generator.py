import csv
import random
from datetime import date, timedelta

hotels = [
    "Grand Montreal Hotel",
    "Hotel Vieux-Port",
    "Le Plateau Boutique",
    "Marriott Downtown Montreal",
    "Hotel Nelligan"
]

positive_reviews = [
    "Absolutely loved my stay! The rooms were spotless and the staff was incredibly friendly.",
    "Perfect in every way. Stunning views, excellent service and the restaurant food was outstanding.",
    "Charming hotel with a great vibe. Staff was warm and helpful. Highly recommend!",
    "One of the best hotels I have ever stayed at. Clean, modern and great location.",
    "Exceptional service from check-in to checkout. The room was spacious and very comfortable.",
    "Loved everything about this place. Great amenities, friendly staff and amazing breakfast.",
    "Beautiful hotel in a perfect location. Will definitely come back again.",
    "Outstanding experience. The concierge went above and beyond to help us plan our trip.",
    "Fantastic stay! Room was clean, bed was comfortable and the view was breathtaking.",
    "Great value for money. Staff was professional and the facilities were top notch.",
]

neutral_reviews = [
    "Average experience. Location was great but the room felt outdated.",
    "Decent hotel overall. Nothing exceptional but nothing terrible either.",
    "Room was okay. Wifi was a bit slow but the location made up for it.",
    "Fairly standard hotel experience. Clean rooms but nothing special.",
    "Check-in was smooth but the room was smaller than expected.",
    "Good location but the amenities were a bit dated compared to the price.",
    "Staff was friendly but the breakfast options were very limited.",
    "Comfortable enough for a short stay but would not choose it for a long trip.",
    "Reasonable price for the location. Room could use some renovating.",
    "Middle of the road experience. Some things great, some things disappointing.",
]

negative_reviews = [
    "Very disappointed. Room was noisy and front desk was completely unhelpful.",
    "Terrible experience. Found the room dirty and nobody seemed to care about complaints.",
    "Would not recommend. AC was broken and it took two days to fix it.",
    "Awful stay. The room smelled musty and the shower had no hot water.",
    "Worst hotel experience ever. Staff was rude and the room was nothing like the photos.",
    "Complete waste of money. Noisy neighbors, thin walls and a broken TV.",
    "Very poor service. Waited over an hour for room service that never arrived.",
    "Shocking condition of the rooms. Stains on the carpet and mold in the bathroom.",
    "Do not stay here. Hidden charges on checkout and manager was dismissive.",
    "Extremely disappointing. Booked a suite and got a standard room with no apology.",
]

first_names = ["Alice","Bob","Claire","David","Emma","Frank","Grace","Henry",
               "Isla","James","Karen","Liam","Mia","Noah","Olivia","Paul",
               "Quinn","Rachel","Sam","Tina","Uma","Victor","Wendy","Xander","Yara"]

last_names = ["Martin","Singh","Dubois","Kim","Wilson","Tremblay","Brown","Patel",
              "Johnson","Lee","Garcia","Wang","Taylor","Anderson","Thomas",
              "Jackson","White","Harris","Lewis","Robinson","Walker","Hall"]

def random_date(start, end):
    delta = end - start
    return start + timedelta(days=random.randint(0, delta.days))

start_date = date(2024, 1, 1)
end_date = date(2024, 12, 31)

rows = []
for i in range(10):
    hotel = random.choice(hotels)
    name = f"{random.choice(first_names)} {random.choice(last_names)}"
    review_date = random_date(start_date, end_date)

    sentiment = random.choices(["positive", "neutral", "negative"], weights=[50, 30, 20])[0]
    if sentiment == "positive":
        review = random.choice(positive_reviews)
        rating = round(random.uniform(4.0, 5.0), 1)
    elif sentiment == "neutral":
        review = random.choice(neutral_reviews)
        rating = round(random.uniform(2.5, 3.9), 1)
    else:
        review = random.choice(negative_reviews)
        rating = round(random.uniform(1.0, 2.4), 1)

    rows.append([hotel, name, review_date, rating, review])

with open("sample_reviews.csv", "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["HOTEL_NAME","REVIEWER_NAME","REVIEW_DATE","RATING","REVIEW_TEXT"])
    writer.writerows(rows)

print(f"✅ Generated {len(rows)} reviews successfully!")
print("📁 Saved to sample_reviews.csv")
EOF
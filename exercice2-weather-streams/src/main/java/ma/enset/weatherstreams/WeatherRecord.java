package ma.enset.weatherstreams;



import java.util.Locale;

/**
 * Représente un relevé météorologique.
 * Stocke la somme des températures, la somme des humidités et le nombre de relevés
 * pour pouvoir calculer les moyennes.
 */
public class WeatherRecord {
    public double totalTemperatureFahrenheit;
    public double totalHumidity;
    public long count;

    public WeatherRecord() {
        this.totalTemperatureFahrenheit = 0.0;
        this.totalHumidity = 0.0;
        this.count = 0;
    }

    public WeatherRecord(double tempF, double humidity) {
        this.totalTemperatureFahrenheit = tempF;
        this.totalHumidity = humidity;
        this.count = 1;
    }

    public double getAverageTemperature() {
        return count == 0 ? 0 : totalTemperatureFahrenheit / count;
    }

    public double getAverageHumidity() {
        return count == 0 ? 0 : totalHumidity / count;
    }

    @Override
    public String toString() {
        return String.format(Locale.US, "Temperature moyenne = %.1f F, Humidite moyenne = %.1f %%",
                getAverageTemperature(), getAverageHumidity());
    }
}